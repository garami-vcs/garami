//! Crash-safe filesystem persistence for native repositories.

use std::collections::{BTreeMap, BTreeSet};
use std::error::Error;
use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufWriter, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use blake2::{Blake2b512, Digest};
use fs4::fs_std::FileExt;
use uuid::Uuid;

use crate::Timestamp;
use crate::encoding::{CodecError, decode_object, decode_state, encode_object, encode_state};
use crate::graph::reachable_with_dependencies;
use crate::memory::related_copy_closure;
use crate::object::{CopyHistory, CopyId, FileId, ObjectId, ObjectKind, StoredObject, SymlinkId};
use crate::state::{
    RepositoryState, StateId, TransactionError, TransactionRequest, TransactionResult,
};

const FORMAT_CONTENTS: &str = "garami-repository-v1\n";
const STREAM_BUFFER_BYTES: usize = 1024 * 1024;
const ARCHIVE_MAGIC: &[u8; 8] = b"GARAMIAR";
const ARCHIVE_VERSION: u32 = 1;
const STATE_RECORD_KIND: u8 = 0;
const MAX_ARCHIVE_METADATA_BYTES: u64 = 256 * 1024 * 1024;
const MAX_ARCHIVE_RECORDS: u64 = 100_000_000;

/// A concrete multi-process native repository backed by one local filesystem.
#[derive(Clone, Debug)]
pub struct FileRepository {
    root: PathBuf,
    copy_cache: Arc<Mutex<Option<BTreeMap<CopyId, CopyHistory>>>>,
}

impl FileRepository {
    /// Creates or opens a v1 native repository at `path`.
    ///
    /// Initialization creates a deterministic empty genesis state. All temporary files, immutable
    /// objects, state snapshots, locks, and head markers live below `path`, ensuring that object
    /// publication uses same-filesystem atomic rename.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] when the layout cannot be created, an existing format marker is
    /// incompatible, or the initial state cannot be published.
    pub fn init(path: impl AsRef<Path>) -> Result<Self, StorageError> {
        let repository = Self {
            root: path.as_ref().to_path_buf(),
            copy_cache: Arc::new(Mutex::new(None)),
        };
        repository.create_layout()?;
        repository.validate_format()?;
        repository.with_ref_lock(|| {
            if repository.head_markers()?.is_empty() {
                let state = genesis_state();
                let state_id = repository.write_state(&state)?;
                repository.add_head_marker(state_id)?;
            }
            Ok(())
        })?;
        repository.current_state_id()?;
        Ok(repository)
    }

    /// Opens an existing v1 native repository.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] when the layout or current head set is invalid.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, StorageError> {
        let repository = Self {
            root: path.as_ref().to_path_buf(),
            copy_cache: Arc::new(Mutex::new(None)),
        };
        repository.validate_format()?;
        repository.current_state_id()?;
        Ok(repository)
    }

    /// Returns the repository's root directory.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.root
    }

    /// Stores an immutable object and returns its semantic identifier.
    ///
    /// Object metadata is encoded with the versioned Garami Prost schema; file and symlink bodies
    /// remain raw bytes. Repeating the same object write is harmless across processes.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] when validation, writing, synchronization, or publication fails.
    pub fn write_object(&self, object: &StoredObject) -> Result<ObjectId, StorageError> {
        if let StoredObject::Commit(commit) = object {
            commit
                .validate()
                .map_err(|error| StorageError::InvalidObject(error.to_string()))?;
        }
        let id = object.id();
        let bytes = encode_object(object);
        ensure_object_size(id.kind(), bytes.len() as u64)?;
        self.install_stream(id, &mut bytes.as_slice())?;
        if matches!(id, ObjectId::Copy(_)) {
            self.invalidate_copy_cache()?;
        }
        Ok(id)
    }

    /// Streams raw file bytes into the immutable object store in one hashing pass.
    ///
    /// Memory usage is bounded by the 1 MiB copy buffer.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] when reading, synchronization, or publication fails.
    pub fn write_file(&self, reader: &mut impl Read) -> Result<FileId, StorageError> {
        let (temp_path, digest) = self.write_raw_temp(reader)?;
        let id = FileId::from_digest(digest);
        self.publish_temp(&temp_path, ObjectId::File(id))?;
        Ok(id)
    }

    /// Writes a UTF-8 symbolic-link target as raw bytes.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] when synchronization or publication fails.
    pub fn write_symlink(&self, target: &str) -> Result<SymlinkId, StorageError> {
        ensure_object_size(ObjectKind::Symlink, target.len() as u64)?;
        let mut bytes = target.as_bytes();
        let (temp_path, digest) = self.write_raw_temp(&mut bytes)?;
        let id = SymlinkId::from_digest(digest);
        self.publish_temp(&temp_path, ObjectId::Symlink(id))?;
        Ok(id)
    }

    /// Installs a streamed object only if its decoded semantic ID matches `expected`.
    ///
    /// The stream is first synchronized to a temporary file. Raw file and symlink payloads are
    /// hashed while streaming; structured metadata is decoded and semantically hashed before the
    /// temporary file is atomically renamed into place.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::HashMismatch`] when the content does not match `expected`.
    pub fn install_stream(
        &self,
        expected: ObjectId,
        reader: &mut impl Read,
    ) -> Result<(), StorageError> {
        let (temp_path, raw_digest) = self.write_raw_temp(reader)?;
        let actual = match Self::verify_temporary_object(&temp_path, expected.kind(), raw_digest) {
            Ok(actual) => actual,
            Err(error) => {
                remove_if_present(&temp_path)?;
                return Err(error);
            }
        };
        if actual != expected {
            remove_if_present(&temp_path)?;
            return Err(StorageError::HashMismatch {
                expected: Box::new(expected),
                actual: Box::new(actual),
            });
        }
        self.publish_temp(&temp_path, expected)?;
        if matches!(expected, ObjectId::Copy(_)) {
            self.invalidate_copy_cache()?;
        }
        Ok(())
    }

    fn verify_temporary_object(
        temp_path: &Path,
        kind: ObjectKind,
        raw_digest: [u8; 64],
    ) -> Result<ObjectId, StorageError> {
        let length = fs::metadata(temp_path)
            .map_err(|error| StorageError::io("inspect temporary object", temp_path, error))?
            .len();
        ensure_object_size(kind, length)?;

        Ok(match kind {
            ObjectKind::File => ObjectId::File(FileId::from_digest(raw_digest)),
            ObjectKind::Symlink => {
                validate_utf8_path(temp_path)?;
                ObjectId::Symlink(SymlinkId::from_digest(raw_digest))
            }
            kind => {
                let bytes =
                    Self::read_bounded_object_path(temp_path, kind, "read temporary metadata")?;
                decode_object(kind, bytes)
                    .map_err(StorageError::codec)?
                    .id()
            }
        })
    }

    /// Reads and verifies an immutable object.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::ObjectNotFound`] for an absent ID and fails closed for malformed or
    /// semantically mismatched content.
    pub fn read_object(&self, id: ObjectId) -> Result<StoredObject, StorageError> {
        let path = self.object_path(id);
        let bytes = match Self::read_bounded_object_path(&path, id.kind(), "read object") {
            Ok(bytes) => bytes,
            Err(StorageError::Io { source, .. }) if source.kind() == io::ErrorKind::NotFound => {
                return Err(StorageError::ObjectNotFound(id));
            }
            Err(error) => return Err(error),
        };
        let object = decode_object(id.kind(), bytes).map_err(StorageError::codec)?;
        let actual = object.id();
        if actual != id {
            return Err(StorageError::HashMismatch {
                expected: Box::new(id),
                actual: Box::new(actual),
            });
        }
        Ok(object)
    }

    /// Opens raw file content without loading it into memory.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::ObjectNotFound`] when the file is absent.
    pub fn open_file(&self, id: FileId) -> Result<File, StorageError> {
        self.open_object(ObjectId::File(id))
    }

    /// Opens the stored bytes for an immutable object without loading them into memory.
    ///
    /// File and symlink objects contain their raw bodies. Structured objects contain their
    /// versioned Prost metadata. Callers exposing these bytes outside the repository must first
    /// constrain `id` to a verified reachable closure.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::ObjectNotFound`] when the object is absent.
    pub fn open_object(&self, id: ObjectId) -> Result<File, StorageError> {
        let path = self.object_path(id);
        match File::open(&path) {
            Ok(file) => Ok(file),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                Err(StorageError::ObjectNotFound(id))
            }
            Err(error) => Err(StorageError::io("open object", path, error)),
        }
    }

    /// Returns the current head, resolving an interrupted old-to-new marker handoff by ancestry.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::UnrelatedHeads`] when no one marker descends from every other
    /// marker. The repository then requires operator `fsck` or repair.
    pub fn current_state_id(&self) -> Result<StateId, StorageError> {
        let heads = self.head_markers()?;
        match heads.as_slice() {
            [] => Err(StorageError::NoHead),
            [head] => Ok(*head),
            _ => {
                let mut descendants = Vec::new();
                for candidate in &heads {
                    if heads
                        .iter()
                        .all(|ancestor| self.is_descendant(*candidate, *ancestor).unwrap_or(false))
                    {
                        descendants.push(*candidate);
                    }
                }
                match descendants.as_slice() {
                    [head] => Ok(*head),
                    _ => Err(StorageError::UnrelatedHeads(heads)),
                }
            }
        }
    }

    /// Reads and verifies a state snapshot.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::StateNotFound`] for an absent ID and fails closed for malformed or
    /// semantically mismatched content.
    pub fn read_state(&self, id: StateId) -> Result<RepositoryState, StorageError> {
        let path = self.state_path(id);
        let bytes = match fs::read(&path) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                return Err(StorageError::StateNotFound(id));
            }
            Err(error) => return Err(StorageError::io("read repository state", path, error)),
        };
        let state = decode_state(&bytes).map_err(StorageError::codec)?;
        let actual = state.id();
        if actual != id {
            return Err(StorageError::StateHashMismatch {
                expected: Box::new(id),
                actual: Box::new(actual),
            });
        }
        Ok(state)
    }

    /// Returns the current complete published state.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] when head resolution or state verification fails.
    pub fn current_state(&self) -> Result<RepositoryState, StorageError> {
        self.read_state(self.current_state_id()?)
    }

    /// Looks up an already committed idempotent request without changing repository state.
    ///
    /// This lets a protocol receiver recognize a retry before checking the request's now-stale
    /// expected state. Reusing the request ID with a different actor, expected state, or ref delta
    /// fails closed.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::IdempotencyConflict`] when the request ID exists with a different
    /// semantic payload, or another storage error when history cannot be verified.
    pub fn committed_transaction(
        &self,
        request: &TransactionRequest,
    ) -> Result<Option<TransactionResult>, StorageError> {
        self.with_ref_lock(|| {
            let current_id = self.current_state_id()?;
            let Some((state_id, state)) =
                self.find_request_in_history(current_id, &request.request_id)?
            else {
                return Ok(None);
            };
            if state.request_digest != request.digest() {
                return Err(StorageError::IdempotencyConflict);
            }
            Ok(Some(TransactionResult {
                state_id,
                state,
                replayed: true,
            }))
        })
    }

    /// Atomically applies a complete shared-reference transaction under the repository file lock.
    ///
    /// Object closure is verified before state publication. The new head marker is synchronized
    /// before the old marker is removed, so a crash yields either one valid head or an
    /// ancestor/descendant pair that readers resolve to the descendant.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] for stale leases, idempotency conflicts, missing reachable
    /// objects, invalid targets, unrelated heads, or any failed durable write.
    pub fn apply_transaction(
        &self,
        request: &TransactionRequest,
    ) -> Result<TransactionResult, StorageError> {
        self.with_ref_lock(|| {
            let current_id = self.current_state_id()?;
            if let Some((state_id, state)) =
                self.find_request_in_history(current_id, &request.request_id)?
            {
                if state.request_digest != request.digest() {
                    return Err(StorageError::IdempotencyConflict);
                }
                return Ok(TransactionResult {
                    state_id,
                    state,
                    replayed: true,
                });
            }

            let current = self.read_state(current_id)?;
            let next = current.apply(request)?;
            let roots = next
                .bookmarks
                .values()
                .chain(next.tags.values())
                .flat_map(|target| target.commit_ids().copied().collect::<Vec<_>>())
                .map(ObjectId::Commit)
                .collect::<Vec<_>>();
            reachable_with_dependencies(roots, |id| self.verify_and_dependencies(id))?;

            let state_id = self.write_state(&next)?;
            self.add_head_marker(state_id)?;
            if state_id != current_id {
                self.remove_head_marker(current_id)?;
            }
            Ok(TransactionResult {
                state_id,
                state: next,
                replayed: false,
            })
        })
    }

    /// Returns every object reachable from the current published refs.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] when a reference closure is incomplete or corrupt.
    pub fn reachable_objects(&self) -> Result<BTreeSet<ObjectId>, StorageError> {
        let state = self.current_state()?;
        let roots = state
            .bookmarks
            .values()
            .chain(state.tags.values())
            .flat_map(|target| target.commit_ids().copied().collect::<Vec<_>>())
            .map(ObjectId::Commit)
            .collect::<Vec<_>>();
        self.reachable_from(roots)
    }

    /// Returns every verified object reachable from the supplied object roots.
    ///
    /// This is the storage boundary used to prepare a fetch for selected published refs. It does
    /// not make the returned objects public by itself; callers must retain the captured state and
    /// reject later reads outside this exact closure.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] when a root or dependency is absent, corrupt, or malformed.
    pub fn reachable_from(
        &self,
        roots: impl IntoIterator<Item = ObjectId>,
    ) -> Result<BTreeSet<ObjectId>, StorageError> {
        reachable_with_dependencies(roots, |id| self.verify_and_dependencies(id))
    }

    /// Verifies one object and returns its direct object dependencies.
    ///
    /// The returned identifiers are not required to exist yet. This allows a streaming push
    /// receiver to install and verify one uploaded object, discover its next dependency round,
    /// and request only the objects still absent from local storage.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] when `id` is absent, corrupt, or malformed.
    pub fn dependencies(&self, id: ObjectId) -> Result<Vec<ObjectId>, StorageError> {
        self.verify_and_dependencies(id)
    }

    /// Finds absent objects in the transitive closure of the supplied roots.
    ///
    /// Existing objects are verified before their dependencies are traversed. Missing objects are
    /// returned as negotiation leaves rather than treated as storage failures, allowing a
    /// restarted push to continue from objects durably installed before the interruption.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] when an existing object is corrupt or cannot be read.
    pub fn missing_dependencies(
        &self,
        roots: impl IntoIterator<Item = ObjectId>,
    ) -> Result<BTreeSet<ObjectId>, StorageError> {
        let mut pending = roots.into_iter().collect::<Vec<_>>();
        let mut visited = BTreeSet::new();
        let mut missing = BTreeSet::new();
        while let Some(id) = pending.pop() {
            if !visited.insert(id) {
                continue;
            }
            match self.verify_and_dependencies(id) {
                Ok(dependencies) => pending.extend(dependencies),
                Err(StorageError::ObjectNotFound(_)) => {
                    missing.insert(id);
                }
                Err(error) => return Err(error),
            }
        }
        Ok(missing)
    }

    /// Scans and lazily caches copy objects, returning parent- and child-related histories.
    ///
    /// The cache is derived and rebuildable. A successful copy-object write invalidates it.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::ObjectNotFound`] when `id` is absent.
    pub fn related_copies(
        &self,
        id: CopyId,
    ) -> Result<BTreeMap<CopyId, CopyHistory>, StorageError> {
        let copies = self.copy_index()?;
        if !copies.contains_key(&id) {
            return Err(StorageError::ObjectNotFound(ObjectId::Copy(id)));
        }
        Ok(related_copy_closure(id, &copies))
    }

    /// Verifies object paths, semantic hashes, state snapshots, head ancestry, and the current
    /// published object closure.
    ///
    /// Individual corruption is accumulated in the report. Failure to enumerate the repository is
    /// returned as [`StorageError`].
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] when repository directories cannot be enumerated.
    pub fn fsck(&self) -> Result<FsckReport, StorageError> {
        let mut report = FsckReport::default();
        let object_ids = self.all_object_ids(&mut report)?;
        for id in &object_ids {
            report.objects_checked += 1;
            if let Err(error) = self.verify_and_dependencies(*id) {
                report.issues.push(FsckIssue {
                    path: self.object_path(*id),
                    message: error.to_string(),
                });
            }
        }
        for id in self.all_state_ids(&mut report)? {
            report.states_checked += 1;
            if let Err(error) = self.read_state(id) {
                report.issues.push(FsckIssue {
                    path: self.state_path(id),
                    message: error.to_string(),
                });
            }
        }
        match self.current_state_id() {
            Ok(_) => {
                if let Err(error) = self.reachable_objects() {
                    report.issues.push(FsckIssue {
                        path: self.root.join("heads"),
                        message: error.to_string(),
                    });
                }
            }
            Err(error) => report.issues.push(FsckIssue {
                path: self.root.join("heads"),
                message: error.to_string(),
            }),
        }
        Ok(report)
    }

    /// Removes unreachable objects older than `young_object_grace`.
    ///
    /// Head resolution and deletion run under the ref lock. Concurrent uploads do not take this
    /// lock, so the grace period must exceed the maximum expected upload duration.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] when reachability cannot be proven or deletion fails.
    pub fn gc(&self, young_object_grace: Duration) -> Result<GcReport, StorageError> {
        let cutoff = SystemTime::now()
            .checked_sub(young_object_grace)
            .unwrap_or(SystemTime::UNIX_EPOCH);
        self.gc_with_cutoff(cutoff)
    }

    /// Removes unreachable objects last modified before `cutoff`.
    ///
    /// This deterministic form is useful for operators and tests that already chose the grace
    /// boundary.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] when reachability cannot be proven or deletion fails.
    pub fn gc_with_cutoff(&self, cutoff: SystemTime) -> Result<GcReport, StorageError> {
        self.with_ref_lock(|| {
            let reachable = self.reachable_objects()?;
            self.remove_unreachable_before(&reachable, cutoff)
        })
    }

    /// Removes old objects outside the closure of an explicit set of roots.
    ///
    /// This form is intended for local Jujutsu backends, whose operation store and index remain
    /// local and therefore are not represented by Garami's shared published refs. Callers must
    /// supply every historical head that the local operation log still retains. Failure to read
    /// any root or dependency aborts before deletion.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] when reachability cannot be proven or deletion fails.
    pub fn gc_reachable_from(
        &self,
        roots: impl IntoIterator<Item = ObjectId>,
        cutoff: SystemTime,
    ) -> Result<GcReport, StorageError> {
        self.with_ref_lock(|| {
            let reachable = self.reachable_from(roots)?;
            self.remove_unreachable_before(&reachable, cutoff)
        })
    }

    /// Exports a captured state, its ancestry, and its reachable object closure.
    ///
    /// The provider-neutral v1 archive is length-delimited. Immutable file bodies are copied
    /// directly, keeping memory bounded by the copy buffer. The ref lock prevents state movement
    /// or garbage collection during capture.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] when integrity verification or archive writing fails.
    pub fn export_archive(&self, writer: &mut impl Write) -> Result<ArchiveReport, StorageError> {
        self.with_ref_lock(|| {
            let head = self.current_state_id()?;
            let states = self.state_history(head)?;
            let reachable = self.reachable_objects()?;
            let record_count = states
                .len()
                .checked_add(reachable.len())
                .ok_or_else(|| StorageError::Archive("archive record count overflow".to_owned()))?;

            write_archive(writer, ARCHIVE_MAGIC, self)?;
            write_archive(writer, &ARCHIVE_VERSION.to_le_bytes(), self)?;
            write_archive(writer, head.as_bytes(), self)?;
            write_archive(writer, &(record_count as u64).to_le_bytes(), self)?;

            for (id, state) in &states {
                let bytes = encode_state(state);
                self.write_archive_record_header(
                    writer,
                    STATE_RECORD_KIND,
                    id.as_bytes(),
                    bytes.len() as u64,
                )?;
                write_archive(writer, &bytes, self)?;
            }
            for id in &reachable {
                let path = self.object_path(*id);
                let file = File::open(&path)
                    .map_err(|error| StorageError::io("open backup object", &path, error))?;
                let length = file
                    .metadata()
                    .map_err(|error| StorageError::io("inspect backup object", &path, error))?
                    .len();
                self.write_archive_record_header(writer, id.kind().code(), id.as_bytes(), length)?;
                let mut reader = io::BufReader::with_capacity(STREAM_BUFFER_BYTES, file);
                io::copy(&mut reader, writer)
                    .map_err(|error| StorageError::io("write backup object", &path, error))?;
            }
            writer
                .flush()
                .map_err(|error| StorageError::io("flush backup archive", &self.root, error))?;
            Ok(ArchiveReport {
                head,
                states: states.len(),
                objects: reachable.len(),
            })
        })
    }

    /// Restores a v1 provider-neutral archive and publishes its captured head.
    ///
    /// Objects and states remain unreachable until every record and the captured closure verify.
    /// The final head switch adds the restored marker before removing previous markers.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] for malformed, truncated, unsupported, or incomplete archives.
    pub fn restore_archive(&self, reader: &mut impl Read) -> Result<ArchiveReport, StorageError> {
        let (head, record_count) = self.read_archive_header(reader)?;
        let mut state_ids = BTreeSet::new();
        let mut object_ids = BTreeSet::new();
        for _ in 0..record_count {
            let kind = read_archive_u8(reader, &self.root)?;
            let mut id_bytes = [0_u8; 64];
            read_archive_exact(reader, &mut id_bytes, &self.root)?;
            let length = read_archive_u64(reader, &self.root)?;
            if kind == STATE_RECORD_KIND {
                if length > MAX_ARCHIVE_METADATA_BYTES {
                    return Err(StorageError::Archive(format!(
                        "state record exceeds metadata limit ({length} bytes)"
                    )));
                }
                let length = usize::try_from(length)
                    .map_err(|_| StorageError::Archive("state record is too large".to_owned()))?;
                let mut bytes = vec![0_u8; length];
                read_archive_exact(reader, &mut bytes, &self.root)?;
                let state = decode_state(&bytes).map_err(StorageError::codec)?;
                let expected = StateId::from_digest(id_bytes);
                let actual = state.id();
                if actual != expected {
                    return Err(StorageError::StateHashMismatch {
                        expected: Box::new(expected),
                        actual: Box::new(actual),
                    });
                }
                self.write_state(&state)?;
                state_ids.insert(expected);
                continue;
            }

            let kind = ObjectKind::from_code(kind).ok_or_else(|| {
                StorageError::Archive(format!("unknown archive object kind {kind}"))
            })?;
            if kind != ObjectKind::File && length > MAX_ARCHIVE_METADATA_BYTES {
                return Err(StorageError::Archive(format!(
                    "{} record exceeds metadata limit ({length} bytes)",
                    kind.as_str()
                )));
            }
            let expected = ObjectId::from_digest(kind, id_bytes);
            let mut record = reader.by_ref().take(length);
            self.install_stream(expected, &mut record)?;
            if record.limit() != 0 {
                return Err(StorageError::Archive(format!(
                    "truncated {} object record {}",
                    kind.as_str(),
                    expected.hex()
                )));
            }
            object_ids.insert(expected);
        }
        let mut trailing = [0_u8; 1];
        if reader
            .read(&mut trailing)
            .map_err(|error| StorageError::io("read archive trailer", &self.root, error))?
            != 0
        {
            return Err(StorageError::Archive(
                "archive contains trailing bytes".to_owned(),
            ));
        }
        if !state_ids.contains(&head) {
            return Err(StorageError::Archive(format!(
                "archive does not contain captured state {head}"
            )));
        }

        let captured = self.read_state(head)?;
        let roots = captured
            .bookmarks
            .values()
            .chain(captured.tags.values())
            .flat_map(|target| target.commit_ids().copied().collect::<Vec<_>>())
            .map(ObjectId::Commit)
            .collect::<Vec<_>>();
        let reachable = reachable_with_dependencies(roots, |id| self.verify_and_dependencies(id))?;
        if !reachable.is_subset(&object_ids) {
            return Err(StorageError::Archive(
                "archive omitted objects reachable from the captured state".to_owned(),
            ));
        }
        self.state_history(head)?;

        self.with_ref_lock(|| {
            let previous_heads = self.head_markers()?;
            self.add_head_marker(head)?;
            for previous in previous_heads {
                if previous != head {
                    self.remove_head_marker(previous)?;
                }
            }
            Ok(())
        })?;
        Ok(ArchiveReport {
            head,
            states: state_ids.len(),
            objects: object_ids.len(),
        })
    }

    fn read_archive_header(&self, reader: &mut impl Read) -> Result<(StateId, u64), StorageError> {
        let mut magic = [0_u8; 8];
        read_archive_exact(reader, &mut magic, &self.root)?;
        if &magic != ARCHIVE_MAGIC {
            return Err(StorageError::Archive(
                "archive magic does not identify Garami v1".to_owned(),
            ));
        }
        let version = read_archive_u32(reader, &self.root)?;
        if version != ARCHIVE_VERSION {
            return Err(StorageError::Archive(format!(
                "unsupported archive version {version}"
            )));
        }
        let mut head_bytes = [0_u8; 64];
        read_archive_exact(reader, &mut head_bytes, &self.root)?;
        let record_count = read_archive_u64(reader, &self.root)?;
        if record_count > MAX_ARCHIVE_RECORDS {
            return Err(StorageError::Archive(format!(
                "archive contains too many records ({record_count})"
            )));
        }
        Ok((StateId::from_digest(head_bytes), record_count))
    }

    fn create_layout(&self) -> Result<(), StorageError> {
        fs::create_dir_all(&self.root)
            .map_err(|error| StorageError::io("create repository", &self.root, error))?;
        for kind in all_object_kinds() {
            let path = self.root.join("objects").join(kind.as_str());
            fs::create_dir_all(&path)
                .map_err(|error| StorageError::io("create object directory", path, error))?;
        }
        for relative in ["states", "heads", "locks", "tmp"] {
            let path = self.root.join(relative);
            fs::create_dir_all(&path)
                .map_err(|error| StorageError::io("create repository directory", path, error))?;
        }
        let format_path = self.root.join("format");
        match OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&format_path)
        {
            Ok(mut file) => {
                file.write_all(FORMAT_CONTENTS.as_bytes())
                    .map_err(|error| {
                        StorageError::io("write format marker", &format_path, error)
                    })?;
                file.sync_all()
                    .map_err(|error| StorageError::io("sync format marker", &format_path, error))?;
                sync_directory(&self.root)?;
            }
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
            Err(error) => {
                return Err(StorageError::io(
                    "create format marker",
                    &format_path,
                    error,
                ));
            }
        }
        let lock_path = self.root.join("locks/refs.lock");
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&lock_path)
            .map_err(|error| StorageError::io("create ref lock", lock_path, error))?;
        lock.sync_all()
            .map_err(|error| StorageError::io("sync ref lock", self.root.join("locks"), error))?;
        Ok(())
    }

    fn validate_format(&self) -> Result<(), StorageError> {
        let path = self.root.join("format");
        let contents = fs::read_to_string(&path)
            .map_err(|error| StorageError::io("read repository format", &path, error))?;
        if contents != FORMAT_CONTENTS {
            return Err(StorageError::UnsupportedFormat(contents));
        }
        Ok(())
    }

    fn write_raw_temp(&self, reader: &mut impl Read) -> Result<(PathBuf, [u8; 64]), StorageError> {
        let temp_path = self.root.join("tmp").join(Uuid::new_v4().to_string());
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temp_path)
            .map_err(|error| StorageError::io("create temporary object", &temp_path, error))?;
        let mut writer = BufWriter::with_capacity(STREAM_BUFFER_BYTES, file);
        let mut hasher = Blake2b512::new();
        let mut buffer = vec![0_u8; STREAM_BUFFER_BYTES];
        loop {
            let count = reader
                .read(&mut buffer)
                .map_err(|error| StorageError::io("read object stream", &temp_path, error))?;
            if count == 0 {
                break;
            }
            writer
                .write_all(&buffer[..count])
                .map_err(|error| StorageError::io("write temporary object", &temp_path, error))?;
            Digest::update(&mut hasher, &buffer[..count]);
        }
        writer
            .flush()
            .map_err(|error| StorageError::io("flush temporary object", &temp_path, error))?;
        writer
            .get_ref()
            .sync_all()
            .map_err(|error| StorageError::io("sync temporary object", &temp_path, error))?;
        drop(writer);
        Ok((temp_path, hasher.finalize().into()))
    }

    fn publish_temp(&self, temp_path: &Path, id: ObjectId) -> Result<(), StorageError> {
        let destination = self.object_path(id);
        let parent = destination
            .parent()
            .expect("an object path always has a shard directory");
        fs::create_dir_all(parent)
            .map_err(|error| StorageError::io("create object shard", parent, error))?;
        match fs::hard_link(temp_path, &destination) {
            Ok(()) => {
                sync_directory(parent)?;
                remove_if_present(temp_path)?;
                sync_directory(&self.root.join("tmp"))?;
            }
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                remove_if_present(temp_path)?;
                self.verify_and_dependencies(id)?;
                return Ok(());
            }
            Err(error) => {
                remove_if_present(temp_path)?;
                return Err(StorageError::io(
                    "atomically publish immutable object",
                    &destination,
                    error,
                ));
            }
        }
        self.verify_and_dependencies(id)?;
        Ok(())
    }

    fn remove_unreachable_before(
        &self,
        reachable: &BTreeSet<ObjectId>,
        cutoff: SystemTime,
    ) -> Result<GcReport, StorageError> {
        let mut fsck_report = FsckReport::default();
        let object_ids = self.all_object_ids(&mut fsck_report)?;
        if !fsck_report.issues.is_empty() {
            return Err(StorageError::InvalidLayout(
                "refusing GC because object paths are malformed".to_owned(),
            ));
        }
        let mut report = GcReport::default();
        for id in object_ids {
            if reachable.contains(&id) {
                report.reachable += 1;
                continue;
            }
            let path = self.object_path(id);
            let modified = fs::metadata(&path)
                .map_err(|error| StorageError::io("inspect GC candidate", &path, error))?
                .modified()
                .map_err(|error| StorageError::io("read GC candidate time", &path, error))?;
            if modified >= cutoff {
                report.young_unreachable += 1;
                continue;
            }
            fs::remove_file(&path)
                .map_err(|error| StorageError::io("remove unreachable object", &path, error))?;
            report.removed += 1;
        }
        self.invalidate_copy_cache()?;
        Ok(report)
    }

    fn verify_and_dependencies(&self, id: ObjectId) -> Result<Vec<ObjectId>, StorageError> {
        match id {
            ObjectId::File(_) => {
                self.verify_raw_object(id, false)?;
                Ok(Vec::new())
            }
            ObjectId::Symlink(_) => {
                self.verify_raw_object(id, true)?;
                Ok(Vec::new())
            }
            ObjectId::Tree(_) => {
                let StoredObject::Tree(tree) = self.read_object(id)? else {
                    unreachable!("tree ID decodes as tree")
                };
                let mut dependencies = Vec::new();
                for (_, value) in tree.entries() {
                    match value {
                        crate::TreeValue::File { id, copy_id, .. } => {
                            dependencies.push(ObjectId::File(*id));
                            if let Some(copy_id) = copy_id {
                                dependencies.push(ObjectId::Copy(*copy_id));
                            }
                        }
                        crate::TreeValue::Symlink(id) => {
                            dependencies.push(ObjectId::Symlink(*id));
                        }
                        crate::TreeValue::Tree(id) => dependencies.push(ObjectId::Tree(*id)),
                        crate::TreeValue::GitSubmodule(_) => {}
                    }
                }
                Ok(dependencies)
            }
            ObjectId::Commit(_) => {
                let StoredObject::Commit(commit) = self.read_object(id)? else {
                    unreachable!("commit ID decodes as commit")
                };
                let commit = *commit;
                let mut dependencies = commit
                    .parents
                    .into_iter()
                    .chain(commit.predecessors)
                    .map(ObjectId::Commit)
                    .collect::<Vec<_>>();
                dependencies.extend(commit.root_tree.terms().iter().copied().map(ObjectId::Tree));
                Ok(dependencies)
            }
            ObjectId::Copy(_) => {
                let StoredObject::Copy(copy) = self.read_object(id)? else {
                    unreachable!("copy ID decodes as copy")
                };
                Ok(copy.parents.into_iter().map(ObjectId::Copy).collect())
            }
        }
    }

    fn verify_raw_object(&self, id: ObjectId, require_utf8: bool) -> Result<(), StorageError> {
        let path = self.object_path(id);
        let file = match File::open(&path) {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                return Err(StorageError::ObjectNotFound(id));
            }
            Err(error) => return Err(StorageError::io("open raw object", &path, error)),
        };
        let mut reader = io::BufReader::with_capacity(STREAM_BUFFER_BYTES, file);
        let mut hasher = Blake2b512::new();
        let mut buffer = vec![0_u8; STREAM_BUFFER_BYTES];
        let mut utf8_tail = Vec::with_capacity(4);
        loop {
            let count = reader
                .read(&mut buffer)
                .map_err(|error| StorageError::io("read raw object", &path, error))?;
            if count == 0 {
                break;
            }
            let bytes = &buffer[..count];
            Digest::update(&mut hasher, bytes);
            if require_utf8 {
                validate_utf8_chunk(&mut utf8_tail, bytes).map_err(StorageError::InvalidObject)?;
            }
        }
        if require_utf8 && !utf8_tail.is_empty() {
            std::str::from_utf8(&utf8_tail)
                .map_err(|error| StorageError::InvalidObject(error.to_string()))?;
        }
        let actual = ObjectId::from_digest(id.kind(), hasher.finalize().into());
        if actual != id {
            return Err(StorageError::HashMismatch {
                expected: Box::new(id),
                actual: Box::new(actual),
            });
        }
        Ok(())
    }

    fn write_state(&self, state: &RepositoryState) -> Result<StateId, StorageError> {
        let id = state.id();
        let destination = self.state_path(id);
        if destination.exists() {
            self.read_state(id)?;
            return Ok(id);
        }
        let parent = destination
            .parent()
            .expect("a state path always has a shard directory");
        fs::create_dir_all(parent)
            .map_err(|error| StorageError::io("create state shard", parent, error))?;
        let temp_path = self.root.join("tmp").join(Uuid::new_v4().to_string());
        let bytes = encode_state(state);
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temp_path)
            .map_err(|error| StorageError::io("create temporary state", &temp_path, error))?;
        file.write_all(&bytes)
            .map_err(|error| StorageError::io("write temporary state", &temp_path, error))?;
        file.sync_all()
            .map_err(|error| StorageError::io("sync temporary state", &temp_path, error))?;
        drop(file);
        match fs::hard_link(&temp_path, &destination) {
            Ok(()) => {
                sync_directory(parent)?;
                remove_if_present(&temp_path)?;
                sync_directory(&self.root.join("tmp"))?;
            }
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                remove_if_present(&temp_path)?;
                self.read_state(id)?;
                return Ok(id);
            }
            Err(error) => {
                remove_if_present(&temp_path)?;
                return Err(StorageError::io(
                    "atomically publish repository state",
                    &destination,
                    error,
                ));
            }
        }
        self.read_state(id)?;
        Ok(id)
    }

    fn state_history(
        &self,
        head: StateId,
    ) -> Result<Vec<(StateId, RepositoryState)>, StorageError> {
        let mut history = Vec::new();
        let mut seen = BTreeSet::new();
        let mut next = Some(head);
        while let Some(id) = next {
            if !seen.insert(id) {
                return Err(StorageError::InvalidLayout(format!(
                    "cycle in repository state ancestry at {id}"
                )));
            }
            let state = self.read_state(id)?;
            next = state.parent;
            history.push((id, state));
        }
        Ok(history)
    }

    fn write_archive_record_header(
        &self,
        writer: &mut impl Write,
        kind: u8,
        id: &[u8; 64],
        length: u64,
    ) -> Result<(), StorageError> {
        write_archive(writer, &[kind], self)?;
        write_archive(writer, id, self)?;
        write_archive(writer, &length.to_le_bytes(), self)
    }

    fn add_head_marker(&self, id: StateId) -> Result<(), StorageError> {
        let path = self.root.join("heads").join(id.hex());
        match OpenOptions::new().write(true).create_new(true).open(&path) {
            Ok(file) => file
                .sync_all()
                .map_err(|error| StorageError::io("sync new head marker", &path, error))?,
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
            Err(error) => {
                return Err(StorageError::io("create new head marker", &path, error));
            }
        }
        sync_directory(&self.root.join("heads"))
    }

    fn remove_head_marker(&self, id: StateId) -> Result<(), StorageError> {
        let path = self.root.join("heads").join(id.hex());
        match fs::remove_file(&path) {
            Ok(()) => sync_directory(&self.root.join("heads")),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(StorageError::io("remove old head marker", path, error)),
        }
    }

    fn head_markers(&self) -> Result<Vec<StateId>, StorageError> {
        let path = self.root.join("heads");
        let entries = fs::read_dir(&path)
            .map_err(|error| StorageError::io("list head markers", &path, error))?;
        let mut heads = Vec::new();
        for entry in entries {
            let entry =
                entry.map_err(|error| StorageError::io("read head marker entry", &path, error))?;
            let name = entry
                .file_name()
                .into_string()
                .map_err(|_| StorageError::InvalidLayout("non-UTF-8 head marker".to_owned()))?;
            let id = name.parse().map_err(|error| {
                StorageError::InvalidLayout(format!("invalid head marker {name:?}: {error}"))
            })?;
            heads.push(id);
        }
        heads.sort_unstable();
        Ok(heads)
    }

    fn is_descendant(&self, descendant: StateId, ancestor: StateId) -> Result<bool, StorageError> {
        let mut seen = BTreeSet::new();
        let mut next = Some(descendant);
        while let Some(id) = next {
            if id == ancestor {
                return Ok(true);
            }
            if !seen.insert(id) {
                return Err(StorageError::InvalidLayout(format!(
                    "cycle in repository state ancestry at {id}"
                )));
            }
            next = self.read_state(id)?.parent;
        }
        Ok(false)
    }

    fn find_request_in_history(
        &self,
        head: StateId,
        request_id: &[u8],
    ) -> Result<Option<(StateId, RepositoryState)>, StorageError> {
        let mut seen = BTreeSet::new();
        let mut next = Some(head);
        while let Some(id) = next {
            if !seen.insert(id) {
                return Err(StorageError::InvalidLayout(format!(
                    "cycle in repository state ancestry at {id}"
                )));
            }
            let state = self.read_state(id)?;
            if state.request_id == request_id {
                return Ok(Some((id, state)));
            }
            next = state.parent;
        }
        Ok(None)
    }

    fn copy_index(&self) -> Result<BTreeMap<CopyId, CopyHistory>, StorageError> {
        let mut cache = self.copy_cache.lock().map_err(|_| StorageError::Poisoned)?;
        if let Some(copies) = cache.as_ref() {
            return Ok(copies.clone());
        }
        let mut report = FsckReport::default();
        let mut copies = BTreeMap::new();
        for id in self.all_object_ids(&mut report)? {
            if let ObjectId::Copy(copy_id) = id {
                let StoredObject::Copy(copy) = self.read_object(id)? else {
                    unreachable!("copy ID decodes as a copy object")
                };
                copies.insert(copy_id, copy);
            }
        }
        if !report.issues.is_empty() {
            return Err(StorageError::InvalidLayout(
                "cannot build copy index with malformed object paths".to_owned(),
            ));
        }
        *cache = Some(copies.clone());
        Ok(copies)
    }

    fn invalidate_copy_cache(&self) -> Result<(), StorageError> {
        let mut cache = self.copy_cache.lock().map_err(|_| StorageError::Poisoned)?;
        *cache = None;
        Ok(())
    }

    fn all_object_ids(&self, report: &mut FsckReport) -> Result<Vec<ObjectId>, StorageError> {
        let mut result = Vec::new();
        for kind in all_object_kinds() {
            let kind_path = self.root.join("objects").join(kind.as_str());
            for shard in fs::read_dir(&kind_path)
                .map_err(|error| StorageError::io("list object kind", &kind_path, error))?
            {
                let shard = shard.map_err(|error| {
                    StorageError::io("read object shard entry", &kind_path, error)
                })?;
                let shard_name = shard.file_name();
                let Some(shard_name) = shard_name.to_str() else {
                    report.issues.push(FsckIssue {
                        path: shard.path(),
                        message: "non-UTF-8 object shard".to_owned(),
                    });
                    continue;
                };
                if shard_name.len() != 2 || !shard.path().is_dir() {
                    report.issues.push(FsckIssue {
                        path: shard.path(),
                        message: "object shard must be a two-hex-digit directory".to_owned(),
                    });
                    continue;
                }
                for entry in fs::read_dir(shard.path())
                    .map_err(|error| StorageError::io("list object shard", shard.path(), error))?
                {
                    let entry = entry.map_err(|error| {
                        StorageError::io("read object entry", shard.path(), error)
                    })?;
                    let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
                        report.issues.push(FsckIssue {
                            path: entry.path(),
                            message: "non-UTF-8 object name".to_owned(),
                        });
                        continue;
                    };
                    let hex = format!("{shard_name}{name}");
                    match hex::decode(&hex)
                        .ok()
                        .and_then(|bytes| ObjectId::from_bytes(kind, bytes).ok())
                    {
                        Some(id) => result.push(id),
                        None => report.issues.push(FsckIssue {
                            path: entry.path(),
                            message: "object path is not a 64-byte hexadecimal ID".to_owned(),
                        }),
                    }
                }
            }
        }
        result.sort_unstable();
        Ok(result)
    }

    fn all_state_ids(&self, report: &mut FsckReport) -> Result<Vec<StateId>, StorageError> {
        let states_path = self.root.join("states");
        let mut result = Vec::new();
        for shard in fs::read_dir(&states_path)
            .map_err(|error| StorageError::io("list state shards", &states_path, error))?
        {
            let shard =
                shard.map_err(|error| StorageError::io("read state shard", &states_path, error))?;
            let shard_name = shard.file_name();
            let Some(shard_name) = shard_name.to_str() else {
                report.issues.push(FsckIssue {
                    path: shard.path(),
                    message: "non-UTF-8 state shard".to_owned(),
                });
                continue;
            };
            if shard_name.len() != 2 || !shard.path().is_dir() {
                report.issues.push(FsckIssue {
                    path: shard.path(),
                    message: "state shard must be a two-hex-digit directory".to_owned(),
                });
                continue;
            }
            for entry in fs::read_dir(shard.path())
                .map_err(|error| StorageError::io("list state shard", shard.path(), error))?
            {
                let entry = entry
                    .map_err(|error| StorageError::io("read state entry", shard.path(), error))?;
                let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
                    report.issues.push(FsckIssue {
                        path: entry.path(),
                        message: "non-UTF-8 state name".to_owned(),
                    });
                    continue;
                };
                let hex = format!("{shard_name}{name}");
                match hex.parse() {
                    Ok(id) => result.push(id),
                    Err(_) => report.issues.push(FsckIssue {
                        path: entry.path(),
                        message: "state path is not a 64-byte hexadecimal ID".to_owned(),
                    }),
                }
            }
        }
        result.sort_unstable();
        Ok(result)
    }

    fn object_path(&self, id: ObjectId) -> PathBuf {
        sharded_path(
            &self.root.join("objects").join(id.kind().as_str()),
            &id.hex(),
        )
    }

    fn state_path(&self, id: StateId) -> PathBuf {
        sharded_path(&self.root.join("states"), &id.hex())
    }

    fn read_bounded_object_path(
        path: &Path,
        kind: ObjectKind,
        operation: &'static str,
    ) -> Result<Vec<u8>, StorageError> {
        let file = File::open(path).map_err(|error| StorageError::io(operation, path, error))?;
        let length = file
            .metadata()
            .map_err(|error| StorageError::io(operation, path, error))?
            .len();
        ensure_object_size(kind, length)?;
        let Some(maximum) = kind.v1_encoded_size_limit() else {
            return fs::read(path).map_err(|error| StorageError::io(operation, path, error));
        };
        let capacity = usize::try_from(length).map_err(|_| StorageError::ObjectTooLarge {
            kind,
            actual: length,
            maximum,
        })?;
        let mut bytes = Vec::with_capacity(capacity);
        file.take(maximum + 1)
            .read_to_end(&mut bytes)
            .map_err(|error| StorageError::io(operation, path, error))?;
        ensure_object_size(kind, bytes.len() as u64)?;
        Ok(bytes)
    }

    fn with_ref_lock<T>(
        &self,
        operation: impl FnOnce() -> Result<T, StorageError>,
    ) -> Result<T, StorageError> {
        let path = self.root.join("locks/refs.lock");
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .map_err(|error| StorageError::io("open ref lock", &path, error))?;
        FileExt::lock_exclusive(&lock)
            .map_err(|error| StorageError::io("lock refs", &path, error))?;
        let result = operation();
        let unlock_result =
            FileExt::unlock(&lock).map_err(|error| StorageError::io("unlock refs", &path, error));
        match (result, unlock_result) {
            (Ok(value), Ok(())) => Ok(value),
            (Err(error), _) | (Ok(_), Err(error)) => Err(error),
        }
    }
}

fn all_object_kinds() -> [ObjectKind; 5] {
    [
        ObjectKind::File,
        ObjectKind::Symlink,
        ObjectKind::Tree,
        ObjectKind::Commit,
        ObjectKind::Copy,
    ]
}

fn genesis_state() -> RepositoryState {
    RepositoryState {
        parent: None,
        bookmarks: BTreeMap::new(),
        tags: BTreeMap::new(),
        request_id: b"garami-genesis".to_vec(),
        request_digest: [0; 64],
        actor_did: "did:garami:system".to_owned(),
        committed_at: Timestamp {
            millis_since_epoch: 0,
            tz_offset_minutes: 0,
        },
        delta: vec![],
    }
}

fn sharded_path(root: &Path, hex: &str) -> PathBuf {
    let (shard, name) = hex.split_at(2);
    root.join(shard).join(name)
}

fn sync_directory(path: &Path) -> Result<(), StorageError> {
    let directory = File::open(path)
        .map_err(|error| StorageError::io("open directory for sync", path, error))?;
    directory
        .sync_all()
        .map_err(|error| StorageError::io("sync directory", path, error))
}

fn remove_if_present(path: &Path) -> Result<(), StorageError> {
    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(StorageError::io("remove temporary file", path, error)),
    }
}

fn ensure_object_size(kind: ObjectKind, actual: u64) -> Result<(), StorageError> {
    let Some(maximum) = kind.v1_encoded_size_limit() else {
        return Ok(());
    };
    if actual <= maximum {
        return Ok(());
    }
    Err(StorageError::ObjectTooLarge {
        kind,
        actual,
        maximum,
    })
}

fn validate_utf8_path(path: &Path) -> Result<(), StorageError> {
    let file = File::open(path)
        .map_err(|error| StorageError::io("open temporary symlink", path, error))?;
    let mut reader = io::BufReader::with_capacity(STREAM_BUFFER_BYTES, file);
    let mut buffer = vec![0_u8; STREAM_BUFFER_BYTES];
    let mut utf8_tail = Vec::with_capacity(4);
    loop {
        let count = reader
            .read(&mut buffer)
            .map_err(|error| StorageError::io("read temporary symlink", path, error))?;
        if count == 0 {
            break;
        }
        validate_utf8_chunk(&mut utf8_tail, &buffer[..count])
            .map_err(StorageError::InvalidObject)?;
    }
    if !utf8_tail.is_empty() {
        std::str::from_utf8(&utf8_tail)
            .map_err(|error| StorageError::InvalidObject(error.to_string()))?;
    }
    Ok(())
}

fn validate_utf8_chunk(tail: &mut Vec<u8>, chunk: &[u8]) -> Result<(), String> {
    if tail.is_empty() {
        match std::str::from_utf8(chunk) {
            Ok(_) => return Ok(()),
            Err(error) if error.error_len().is_some() => return Err(error.to_string()),
            Err(error) => {
                tail.extend_from_slice(&chunk[error.valid_up_to()..]);
                return Ok(());
            }
        }
    }

    let mut combined = Vec::with_capacity(tail.len() + chunk.len());
    combined.extend_from_slice(tail);
    combined.extend_from_slice(chunk);
    match std::str::from_utf8(&combined) {
        Ok(_) => {
            tail.clear();
            Ok(())
        }
        Err(error) if error.error_len().is_some() => Err(error.to_string()),
        Err(error) => {
            tail.clear();
            tail.extend_from_slice(&combined[error.valid_up_to()..]);
            Ok(())
        }
    }
}

fn write_archive(
    writer: &mut impl Write,
    bytes: &[u8],
    repository: &FileRepository,
) -> Result<(), StorageError> {
    writer
        .write_all(bytes)
        .map_err(|error| StorageError::io("write backup archive", &repository.root, error))
}

fn read_archive_exact(
    reader: &mut impl Read,
    bytes: &mut [u8],
    repository_path: &Path,
) -> Result<(), StorageError> {
    reader
        .read_exact(bytes)
        .map_err(|error| StorageError::io("read backup archive", repository_path, error))
}

fn read_archive_u8(reader: &mut impl Read, repository_path: &Path) -> Result<u8, StorageError> {
    let mut bytes = [0_u8; 1];
    read_archive_exact(reader, &mut bytes, repository_path)?;
    Ok(bytes[0])
}

fn read_archive_u32(reader: &mut impl Read, repository_path: &Path) -> Result<u32, StorageError> {
    let mut bytes = [0_u8; 4];
    read_archive_exact(reader, &mut bytes, repository_path)?;
    Ok(u32::from_le_bytes(bytes))
}

fn read_archive_u64(reader: &mut impl Read, repository_path: &Path) -> Result<u64, StorageError> {
    let mut bytes = [0_u8; 8];
    read_archive_exact(reader, &mut bytes, repository_path)?;
    Ok(u64::from_le_bytes(bytes))
}

/// Summary of an exported or restored provider-neutral archive.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ArchiveReport {
    /// Captured published state.
    pub head: StateId,
    /// State snapshots included.
    pub states: usize,
    /// Reachable immutable objects included.
    pub objects: usize,
}

/// One integrity issue found by [`FileRepository::fsck`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FsckIssue {
    /// Affected repository path.
    pub path: PathBuf,
    /// Human-readable validation failure.
    pub message: String,
}

/// Aggregate result of a repository integrity check.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct FsckReport {
    /// Immutable objects checked.
    pub objects_checked: usize,
    /// Repository-state snapshots checked.
    pub states_checked: usize,
    /// Integrity issues. An empty list means the checked contracts held.
    pub issues: Vec<FsckIssue>,
}

impl FsckReport {
    /// Returns whether no integrity issue was found.
    #[must_use]
    pub fn is_clean(&self) -> bool {
        self.issues.is_empty()
    }
}

/// Result counters from reachability garbage collection.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct GcReport {
    /// Reachable objects retained.
    pub reachable: usize,
    /// Unreachable but young objects retained.
    pub young_unreachable: usize,
    /// Old unreachable objects removed.
    pub removed: usize,
}

/// Reports a native filesystem repository failure.
#[derive(Debug)]
#[non_exhaustive]
pub enum StorageError {
    /// A filesystem operation failed.
    Io {
        /// Operation being attempted.
        operation: &'static str,
        /// Affected path.
        path: PathBuf,
        /// Underlying I/O error.
        source: io::Error,
    },
    /// The repository format marker is unsupported.
    UnsupportedFormat(String),
    /// The repository layout is structurally invalid.
    InvalidLayout(String),
    /// A backup archive was malformed or incomplete.
    Archive(String),
    /// No head marker exists.
    NoHead,
    /// Head markers do not form one ancestor chain.
    UnrelatedHeads(Vec<StateId>),
    /// An object was absent.
    ObjectNotFound(ObjectId),
    /// A repository state was absent.
    StateNotFound(StateId),
    /// An object's semantic ID did not match its path or expected upload ID.
    HashMismatch {
        /// Expected typed ID.
        expected: Box<ObjectId>,
        /// Actual typed ID.
        actual: Box<ObjectId>,
    },
    /// A state's semantic ID did not match its path.
    StateHashMismatch {
        /// Expected state ID.
        expected: Box<StateId>,
        /// Actual state ID.
        actual: Box<StateId>,
    },
    /// An encoded object exceeded its v1 kind-specific bound.
    ObjectTooLarge {
        /// Rejected object kind.
        kind: ObjectKind,
        /// Encoded bytes supplied.
        actual: u64,
        /// Maximum encoded bytes allowed by v1.
        maximum: u64,
    },
    /// Versioned metadata was invalid.
    InvalidMetadata(String),
    /// A domain object was invalid.
    InvalidObject(String),
    /// A request ID was reused with different content.
    IdempotencyConflict,
    /// A shared-reference transition failed.
    Transaction(Box<TransactionError>),
    /// The derived copy cache lock was poisoned.
    Poisoned,
}

impl StorageError {
    fn io(operation: &'static str, path: impl Into<PathBuf>, source: io::Error) -> Self {
        Self::Io {
            operation,
            path: path.into(),
            source,
        }
    }

    #[expect(
        clippy::needless_pass_by_value,
        reason = "this is a map_err adapter that consumes CodecError"
    )]
    fn codec(error: CodecError) -> Self {
        Self::InvalidMetadata(error.to_string())
    }
}

impl fmt::Display for StorageError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io {
                operation, path, ..
            } => write!(formatter, "{operation} at {} failed", path.display()),
            Self::UnsupportedFormat(contents) => {
                write!(
                    formatter,
                    "unsupported repository format marker {contents:?}"
                )
            }
            Self::InvalidLayout(message) => {
                write!(formatter, "invalid repository layout: {message}")
            }
            Self::Archive(message) => write!(formatter, "invalid backup archive: {message}"),
            Self::NoHead => formatter.write_str("repository has no published state head"),
            Self::UnrelatedHeads(heads) => {
                write!(formatter, "repository has unrelated state heads: {heads:?}")
            }
            Self::ObjectNotFound(id) => {
                write!(
                    formatter,
                    "{} object {} not found",
                    id.kind().as_str(),
                    id.hex()
                )
            }
            Self::StateNotFound(id) => write!(formatter, "repository state {id} not found"),
            Self::HashMismatch { expected, actual } => write!(
                formatter,
                "{} object hash mismatch: expected {}, got {}",
                expected.kind().as_str(),
                expected.hex(),
                actual.hex()
            ),
            Self::StateHashMismatch { expected, actual } => {
                write!(
                    formatter,
                    "state hash mismatch: expected {expected}, got {actual}"
                )
            }
            Self::ObjectTooLarge {
                kind,
                actual,
                maximum,
            } => write!(
                formatter,
                "{} object is {actual} encoded bytes; v1 allows at most {maximum}",
                kind.as_str()
            ),
            Self::InvalidMetadata(message) => write!(formatter, "invalid metadata: {message}"),
            Self::InvalidObject(message) => write!(formatter, "invalid object: {message}"),
            Self::IdempotencyConflict => {
                formatter.write_str("request ID was already used with a different payload")
            }
            Self::Transaction(error) => error.fmt(formatter),
            Self::Poisoned => formatter.write_str("derived copy-index lock is poisoned"),
        }
    }
}

impl Error for StorageError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Io { source, .. } => Some(source),
            Self::Transaction(error) => Some(error),
            _ => None,
        }
    }
}

impl From<TransactionError> for StorageError {
    fn from(error: TransactionError) -> Self {
        Self::Transaction(Box::new(error))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};
    use std::io::{self, Cursor, Read as _};
    use std::sync::{Arc, Barrier};
    use std::thread;
    use std::time::{Duration, SystemTime};

    use super::{FileRepository, STREAM_BUFFER_BYTES, StorageError};
    use crate::{
        Commit, CopyHistory, Merge, NativeChangeId, ObjectId, ObjectKind, RefKind, RefName,
        RefTarget, RefUpdate, RepoPath, RepositoryState, Signature, StoredObject, SymlinkId,
        Timestamp, TransactionRequest, Tree, TreeValue,
    };

    fn publishable_graph(repository: &FileRepository) -> crate::CommitId {
        let tree = StoredObject::Tree(Tree::default());
        let ObjectId::Tree(tree_id) = repository.write_object(&tree).expect("store tree") else {
            unreachable!()
        };
        let signature = Signature {
            name: String::new(),
            email: String::new(),
            timestamp: Timestamp {
                millis_since_epoch: 0,
                tz_offset_minutes: 0,
            },
        };
        let commit = StoredObject::Commit(Box::new(Commit {
            parents: vec![],
            predecessors: vec![],
            root_tree: Merge::resolved(tree_id),
            conflict_labels: Merge::resolved(String::new()),
            change_id: NativeChangeId::from_bytes_exact([1; 16]),
            description: String::new(),
            author: signature.clone(),
            committer: signature,
            secure_signature: None,
        }));
        let ObjectId::Commit(commit_id) = repository.write_object(&commit).expect("store commit")
        else {
            unreachable!()
        };
        commit_id
    }

    #[test]
    fn streamed_file_round_trips_without_git_storage() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let repository = FileRepository::init(directory.path()).expect("initialize");
        let contents = vec![7_u8; 3 * 1024 * 1024 + 17];

        let id = repository
            .write_file(&mut Cursor::new(&contents))
            .expect("write file");
        let mut stored = Vec::new();
        repository
            .open_file(id)
            .expect("open file")
            .read_to_end(&mut stored)
            .expect("read file");

        assert_eq!(stored, contents);
        assert!(!directory.path().join(".git").exists());
    }

    #[test]
    fn selected_roots_have_a_streamable_verified_closure() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let repository = FileRepository::init(directory.path()).expect("initialize");
        let commit_id = publishable_graph(&repository);
        let commit_object_id = ObjectId::Commit(commit_id);

        let reachable = repository
            .reachable_from([commit_object_id])
            .expect("walk selected root");
        let dependencies = repository
            .dependencies(commit_object_id)
            .expect("inspect direct dependencies");
        let mut encoded_commit = Vec::new();
        repository
            .open_object(commit_object_id)
            .expect("open commit bytes")
            .read_to_end(&mut encoded_commit)
            .expect("read commit bytes");

        assert!(reachable.contains(&commit_object_id));
        assert_eq!(reachable.len(), 2);
        assert_eq!(dependencies.len(), 1);
        assert!(!encoded_commit.is_empty());
    }

    #[test]
    fn missing_dependency_scan_resumes_a_partially_installed_push() {
        let source_directory = tempfile::tempdir().expect("source directory");
        let source = FileRepository::init(source_directory.path()).expect("initialize source");
        let commit_id = publishable_graph(&source);
        let commit_object_id = ObjectId::Commit(commit_id);
        let [tree_id] = source
            .dependencies(commit_object_id)
            .expect("commit dependency")
            .try_into()
            .expect("one root tree");
        let mut encoded_commit = Vec::new();
        source
            .open_object(commit_object_id)
            .expect("open commit")
            .read_to_end(&mut encoded_commit)
            .expect("read commit");

        let target_directory = tempfile::tempdir().expect("target directory");
        let target = FileRepository::init(target_directory.path()).expect("initialize target");
        target
            .install_stream(commit_object_id, &mut Cursor::new(encoded_commit))
            .expect("install commit before interruption");

        assert_eq!(
            target
                .missing_dependencies([commit_object_id])
                .expect("resume dependency scan"),
            BTreeSet::from([tree_id])
        );
    }

    #[test]
    fn symlink_utf8_verification_handles_a_codepoint_across_buffer_boundary() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let repository = FileRepository::init(directory.path()).expect("initialize");
        let target = format!("{}€", "a".repeat(STREAM_BUFFER_BYTES - 1));

        let id = repository.write_symlink(&target).expect("write symlink");

        assert_eq!(
            repository
                .read_object(ObjectId::Symlink(id))
                .expect("read symlink"),
            StoredObject::Symlink(target)
        );
        assert!(repository.fsck().expect("fsck").is_clean());
    }

    #[test]
    fn symlink_size_limit_accepts_boundary_and_rejects_next_byte() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let repository = FileRepository::init(directory.path()).expect("initialize");
        let maximum = ObjectKind::Symlink
            .v1_encoded_size_limit()
            .expect("symlinks are bounded");
        let target = "a".repeat(usize::try_from(maximum).expect("limit fits usize"));

        repository
            .write_symlink(&target)
            .expect("boundary-sized symlink");
        let expected = ObjectId::Symlink(SymlinkId::from_digest([9; 64]));
        let mut oversized = io::repeat(b'a').take(maximum + 1);
        let error = repository
            .install_stream(expected, &mut oversized)
            .expect_err("next byte exceeds symlink limit");

        assert!(matches!(
            error,
            StorageError::ObjectTooLarge {
                kind: ObjectKind::Symlink,
                actual,
                maximum: limit,
            } if actual == maximum + 1 && limit == maximum
        ));
        assert!(
            std::fs::read_dir(directory.path().join("tmp"))
                .expect("list temporary objects")
                .next()
                .is_none(),
            "rejected uploads must not leave temporary files"
        );
    }

    #[test]
    fn structured_object_is_rejected_before_oversized_decode() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let repository = FileRepository::init(directory.path()).expect("initialize");
        let maximum = ObjectKind::Commit
            .v1_encoded_size_limit()
            .expect("commit metadata is bounded");
        let expected = ObjectId::Commit(crate::CommitId::from_digest([8; 64]));
        let mut oversized = io::repeat(0).take(maximum + 1);

        let error = repository
            .install_stream(expected, &mut oversized)
            .expect_err("oversized metadata must not be decoded");

        assert!(matches!(
            error,
            StorageError::ObjectTooLarge {
                kind: ObjectKind::Commit,
                actual,
                maximum: limit,
            } if actual == maximum + 1 && limit == maximum
        ));
    }

    #[test]
    fn transaction_is_durable_and_idempotent_across_reopen() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let repository = FileRepository::init(directory.path()).expect("initialize");
        let commit_id = publishable_graph(&repository);
        let request = TransactionRequest {
            expected_state: repository.current_state_id().expect("head"),
            request_id: vec![1],
            actor_did: "did:plc:actor".to_owned(),
            committed_at: Timestamp {
                millis_since_epoch: 1,
                tz_offset_minutes: 0,
            },
            updates: vec![RefUpdate {
                kind: RefKind::Bookmark,
                name: RefName::new("main").expect("valid name"),
                expected: RefTarget::absent(),
                target: RefTarget::normal(commit_id),
            }],
        };

        let first = repository.apply_transaction(&request).expect("publish");
        let reopened = FileRepository::open(directory.path()).expect("reopen");
        let found = reopened
            .committed_transaction(&request)
            .expect("look up request")
            .expect("request was committed");
        let replay = reopened.apply_transaction(&request).expect("replay");

        assert_eq!(first.state_id, found.state_id);
        assert!(found.replayed);
        assert_eq!(first.state_id, replay.state_id);
        assert!(replay.replayed);
        assert!(reopened.fsck().expect("fsck").is_clean());
    }

    #[test]
    fn mismatched_stream_never_becomes_visible() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let repository = FileRepository::init(directory.path()).expect("initialize");
        let expected = ObjectId::File(crate::FileId::from_digest([9; 64]));

        assert!(matches!(
            repository.install_stream(expected, &mut Cursor::new(b"different")),
            Err(StorageError::HashMismatch { .. })
        ));
        assert!(matches!(
            repository.read_object(expected),
            Err(StorageError::ObjectNotFound(_))
        ));
    }

    #[test]
    fn gc_keeps_young_uploads_and_removes_old_unreachable_objects() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let repository = FileRepository::init(directory.path()).expect("initialize");
        let id = repository
            .write_file(&mut Cursor::new(b"unreachable"))
            .expect("write file");

        let keep = repository
            .gc(Duration::from_secs(60))
            .expect("keep young object");
        assert_eq!(keep.young_unreachable, 1);
        let remove = repository
            .gc_with_cutoff(SystemTime::now() + Duration::from_secs(1))
            .expect("remove old object");
        assert_eq!(remove.removed, 1);
        assert!(matches!(
            repository.read_object(ObjectId::File(id)),
            Err(StorageError::ObjectNotFound(_))
        ));
    }

    #[test]
    fn explicit_root_gc_preserves_local_operation_heads() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let repository = FileRepository::init(directory.path()).expect("initialize");
        let retained = repository
            .write_file(&mut Cursor::new(b"retained"))
            .expect("write retained file");
        let discarded = repository
            .write_file(&mut Cursor::new(b"discarded"))
            .expect("write discarded file");

        let report = repository
            .gc_reachable_from(
                [ObjectId::File(retained)],
                SystemTime::now() + Duration::from_secs(1),
            )
            .expect("collect from explicit local roots");

        assert_eq!(report.reachable, 1);
        assert_eq!(report.removed, 1);
        repository
            .open_file(retained)
            .expect("retained root remains readable");
        assert!(matches!(
            repository.open_file(discarded),
            Err(StorageError::ObjectNotFound(_))
        ));
    }

    #[test]
    fn copy_lookup_scans_lazily_and_invalidates_after_writes() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let repository = FileRepository::init(directory.path()).expect("initialize");
        let parent = StoredObject::Copy(CopyHistory {
            current_path: RepoPath::new("a").expect("valid path"),
            parents: vec![],
            salt: vec![1],
        });
        let ObjectId::Copy(parent_id) = repository.write_object(&parent).expect("write parent")
        else {
            unreachable!()
        };
        let child = StoredObject::Copy(CopyHistory {
            current_path: RepoPath::new("b").expect("valid path"),
            parents: vec![parent_id],
            salt: vec![2],
        });
        let ObjectId::Copy(child_id) = repository.write_object(&child).expect("write child") else {
            unreachable!()
        };

        assert_eq!(
            repository
                .related_copies(parent_id)
                .expect("first scan")
                .keys()
                .copied()
                .collect::<BTreeSet<_>>(),
            BTreeSet::from([parent_id, child_id])
        );

        let grandchild = StoredObject::Copy(CopyHistory {
            current_path: RepoPath::new("c").expect("valid path"),
            parents: vec![child_id],
            salt: vec![3],
        });
        let ObjectId::Copy(grandchild_id) = repository
            .write_object(&grandchild)
            .expect("write grandchild")
        else {
            unreachable!()
        };
        assert_eq!(
            repository
                .related_copies(parent_id)
                .expect("rescan after invalidation")
                .keys()
                .copied()
                .collect::<BTreeSet<_>>(),
            BTreeSet::from([parent_id, child_id, grandchild_id])
        );
    }

    #[test]
    fn concurrent_writers_publish_one_immutable_object() {
        let directory = tempfile::tempdir().expect("temporary directory");
        FileRepository::init(directory.path()).expect("initialize");
        let path = Arc::new(directory.path().to_path_buf());
        let barrier = Arc::new(Barrier::new(8));
        let handles = (0..8)
            .map(|_| {
                let path = Arc::clone(&path);
                let barrier = Arc::clone(&barrier);
                thread::spawn(move || {
                    let repository = FileRepository::open(path.as_ref()).expect("open");
                    barrier.wait();
                    repository
                        .write_file(&mut Cursor::new(vec![42_u8; 1024 * 1024]))
                        .expect("publish")
                })
            })
            .collect::<Vec<_>>();
        let ids = handles
            .into_iter()
            .map(|handle| handle.join().expect("writer thread"))
            .collect::<BTreeSet<_>>();

        assert_eq!(ids.len(), 1);
        assert!(
            FileRepository::open(path.as_ref())
                .expect("open")
                .fsck()
                .expect("fsck")
                .is_clean()
        );
    }

    #[test]
    fn ref_lock_serializes_stale_multi_open_pushes() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let repository = FileRepository::init(directory.path()).expect("initialize");
        let commit_id = publishable_graph(&repository);
        let expected_state = repository.current_state_id().expect("head");
        let path = Arc::new(directory.path().to_path_buf());
        let barrier = Arc::new(Barrier::new(2));
        let handles = ["one", "two"].map(|name| {
            let path = Arc::clone(&path);
            let barrier = Arc::clone(&barrier);
            thread::spawn(move || {
                let repository = FileRepository::open(path.as_ref()).expect("open");
                let request = TransactionRequest {
                    expected_state,
                    request_id: name.as_bytes().to_vec(),
                    actor_did: "did:plc:actor".to_owned(),
                    committed_at: Timestamp {
                        millis_since_epoch: 1,
                        tz_offset_minutes: 0,
                    },
                    updates: vec![RefUpdate {
                        kind: RefKind::Bookmark,
                        name: RefName::new(name).expect("valid name"),
                        expected: RefTarget::absent(),
                        target: RefTarget::normal(commit_id),
                    }],
                };
                barrier.wait();
                repository.apply_transaction(&request)
            })
        });
        let results = handles.map(|handle| handle.join().expect("push thread"));

        assert_eq!(results.iter().filter(|result| result.is_ok()).count(), 1);
        assert_eq!(results.iter().filter(|result| result.is_err()).count(), 1);
        let reopened = FileRepository::open(path.as_ref()).expect("open");
        assert_eq!(reopened.current_state().expect("state").bookmarks.len(), 1);
        assert_eq!(reopened.head_markers().expect("heads").len(), 1);
    }

    #[test]
    fn reader_selects_descendant_after_interrupted_head_handoff() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let repository = FileRepository::init(directory.path()).expect("initialize");
        let old_head = repository.current_state_id().expect("old head");
        let commit_id = publishable_graph(&repository);
        let request = TransactionRequest {
            expected_state: old_head,
            request_id: vec![1],
            actor_did: "did:plc:actor".to_owned(),
            committed_at: Timestamp {
                millis_since_epoch: 1,
                tz_offset_minutes: 0,
            },
            updates: vec![RefUpdate {
                kind: RefKind::Bookmark,
                name: RefName::new("main").expect("valid name"),
                expected: RefTarget::absent(),
                target: RefTarget::normal(commit_id),
            }],
        };
        let new_head = repository
            .apply_transaction(&request)
            .expect("publish")
            .state_id;
        repository
            .add_head_marker(old_head)
            .expect("recreate interrupted old marker");

        assert_eq!(repository.current_state_id().expect("resolve"), new_head);
        assert!(repository.fsck().expect("fsck").is_clean());
    }

    #[test]
    fn unrelated_heads_fail_closed_and_fsck_reports_them() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let repository = FileRepository::init(directory.path()).expect("initialize");
        let unrelated = RepositoryState {
            parent: None,
            bookmarks: BTreeMap::new(),
            tags: BTreeMap::new(),
            request_id: b"other-root".to_vec(),
            request_digest: [8; 64],
            actor_did: "did:plc:other".to_owned(),
            committed_at: Timestamp {
                millis_since_epoch: 9,
                tz_offset_minutes: 0,
            },
            delta: vec![],
        };
        let unrelated_id = repository.write_state(&unrelated).expect("write state");
        repository
            .add_head_marker(unrelated_id)
            .expect("add unrelated head");

        assert!(matches!(
            repository.current_state_id(),
            Err(StorageError::UnrelatedHeads(_))
        ));
        assert!(!repository.fsck().expect("fsck").is_clean());
    }

    #[test]
    fn reachability_verifies_large_file_leaf_with_bounded_buffers() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let repository = FileRepository::init(directory.path()).expect("initialize");
        let file_id = repository
            .write_file(&mut RepeatingReader {
                remaining: 32 * 1024 * 1024,
            })
            .expect("stream file");
        let copy = StoredObject::Copy(CopyHistory {
            current_path: RepoPath::new("large.bin").expect("valid path"),
            parents: vec![],
            salt: vec![],
        });
        let ObjectId::Copy(copy_id) = repository.write_object(&copy).expect("store copy") else {
            unreachable!()
        };
        let tree = StoredObject::Tree(
            Tree::new(vec![(
                "large.bin".to_owned(),
                TreeValue::File {
                    id: file_id,
                    executable: false,
                    copy_id: Some(copy_id),
                },
            )])
            .expect("valid tree"),
        );
        let ObjectId::Tree(tree_id) = repository.write_object(&tree).expect("store tree") else {
            unreachable!()
        };
        let signature = Signature {
            name: String::new(),
            email: String::new(),
            timestamp: Timestamp {
                millis_since_epoch: 0,
                tz_offset_minutes: 0,
            },
        };
        let commit = StoredObject::Commit(Box::new(Commit {
            parents: vec![],
            predecessors: vec![],
            root_tree: Merge::resolved(tree_id),
            conflict_labels: Merge::resolved(String::new()),
            change_id: NativeChangeId::from_bytes_exact([5; 16]),
            description: String::new(),
            author: signature.clone(),
            committer: signature,
            secure_signature: None,
        }));
        let ObjectId::Commit(commit_id) = repository.write_object(&commit).expect("store commit")
        else {
            unreachable!()
        };
        let request = TransactionRequest {
            expected_state: repository.current_state_id().expect("head"),
            request_id: vec![6],
            actor_did: "did:plc:actor".to_owned(),
            committed_at: Timestamp {
                millis_since_epoch: 7,
                tz_offset_minutes: 0,
            },
            updates: vec![RefUpdate {
                kind: RefKind::Bookmark,
                name: RefName::new("main").expect("valid name"),
                expected: RefTarget::absent(),
                target: RefTarget::normal(commit_id),
            }],
        };

        repository.apply_transaction(&request).expect("publish");
        assert_eq!(repository.reachable_objects().expect("walk").len(), 4);
    }

    #[test]
    fn archive_restores_the_same_state_and_object_graph() {
        let source_directory = tempfile::tempdir().expect("source directory");
        let source = FileRepository::init(source_directory.path()).expect("initialize source");
        let commit_id = publishable_graph(&source);
        let request = TransactionRequest {
            expected_state: source.current_state_id().expect("head"),
            request_id: vec![1],
            actor_did: "did:plc:actor".to_owned(),
            committed_at: Timestamp {
                millis_since_epoch: 1,
                tz_offset_minutes: 0,
            },
            updates: vec![RefUpdate {
                kind: RefKind::Bookmark,
                name: RefName::new("main").expect("valid name"),
                expected: RefTarget::absent(),
                target: RefTarget::normal(commit_id),
            }],
        };
        let source_head = source
            .apply_transaction(&request)
            .expect("publish")
            .state_id;
        let mut archive = Vec::new();
        let export = source.export_archive(&mut archive).expect("export");

        let destination_directory = tempfile::tempdir().expect("destination directory");
        let destination =
            FileRepository::init(destination_directory.path()).expect("initialize destination");
        let restore = destination
            .restore_archive(&mut Cursor::new(archive))
            .expect("restore");

        assert_eq!(export, restore);
        assert_eq!(destination.current_state_id().expect("head"), source_head);
        assert_eq!(
            destination.reachable_objects().expect("destination graph"),
            source.reachable_objects().expect("source graph")
        );
        assert!(destination.fsck().expect("fsck").is_clean());
    }

    struct RepeatingReader {
        remaining: usize,
    }

    impl io::Read for RepeatingReader {
        fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
            let count = self.remaining.min(buffer.len());
            buffer[..count].fill(0x5a);
            self.remaining -= count;
            Ok(count)
        }
    }
}
