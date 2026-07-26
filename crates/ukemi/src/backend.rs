use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::io::{Seek as _, SeekFrom, Write as _};
use std::path::Path;
use std::pin::Pin;
use std::time::SystemTime;

use async_trait::async_trait;
use futures::io::AllowStdIo;
use futures::{AsyncRead, AsyncReadExt as _};
use garami::object::{CHANGE_ID_LENGTH, ID_LENGTH};
use garami::{
    Commit as NativeCommit, CommitId as NativeCommitId, CopyHistory as NativeCopyHistory,
    CopyId as NativeCopyId, FileId as NativeFileId, FileRepository, Merge as NativeMerge,
    NativeChangeId, ObjectId as NativeObjectId, RepoPath as NativeRepoPath,
    SecureSignature as NativeSecureSignature, Signature as NativeSignature,
    StoredObject as NativeStoredObject, SymlinkId as NativeSymlinkId, Timestamp as NativeTimestamp,
    Tree as NativeTree, TreeId as NativeTreeId, TreeValue as NativeTreeValue,
};
use jj_lib::backend::{
    Backend, BackendError, BackendInitError, BackendLoadError, BackendResult, ChangeId, Commit,
    CommitId, CopyHistory, CopyId, CopyRecord, FileId, MillisSinceEpoch, RelatedCopy, SecureSig,
    Signature, SigningFn, SymlinkId, Timestamp, Tree, TreeId, TreeValue,
};
use jj_lib::index::Index;
use jj_lib::merge::Merge;
use jj_lib::object_id::ObjectId as JjObjectId;
use jj_lib::repo::StoreFactories;
use jj_lib::repo_path::{RepoPath, RepoPathBuf, RepoPathComponentBuf};
use tempfile::NamedTempFile;

const STREAM_BUFFER_BYTES: usize = 1024 * 1024;

/// The local native backend loaded by stock `jj`.
///
/// All files, symlinks, copy histories, trees, and commits are stored in one
/// [`FileRepository`]. Jujutsu's operation, operation-heads, workspace, and
/// index stores remain separate local stores selected by `jj_lib`.
#[derive(Debug)]
pub struct UkemiBackend {
    repository: FileRepository,
    root_commit_id: CommitId,
    root_change_id: ChangeId,
    empty_tree_id: TreeId,
}

impl UkemiBackend {
    /// The stable store-factory name written to `.jj/repo/store/type`.
    #[must_use]
    pub const fn name() -> &'static str {
        "ukemi"
    }

    /// Verifies and installs one fetched Garami object.
    ///
    /// The object remains unreachable until the caller commits the associated
    /// remote-reference update through Jujutsu's normal local transaction.
    ///
    /// # Errors
    ///
    /// Returns [`garami::StorageError`] when the stream is malformed, has the
    /// wrong semantic ID, or cannot be published durably.
    pub fn install_object(
        &self,
        expected: NativeObjectId,
        reader: &mut impl std::io::Read,
    ) -> Result<(), garami::StorageError> {
        self.repository.install_stream(expected, reader)
    }

    /// Returns the verified closure reachable from `roots`.
    ///
    /// Callers use the returned set to constrain which local objects may be
    /// uploaded for a push.
    ///
    /// # Errors
    ///
    /// Returns [`garami::StorageError`] when any root or dependency is absent
    /// or corrupt.
    pub fn reachable_from(
        &self,
        roots: impl IntoIterator<Item = NativeObjectId>,
    ) -> Result<BTreeSet<NativeObjectId>, garami::StorageError> {
        self.repository.reachable_from(roots)
    }

    /// Opens the stored wire bytes for an object selected from a verified closure.
    ///
    /// # Errors
    ///
    /// Returns [`garami::StorageError`] when the object is absent or cannot be
    /// opened.
    pub fn open_object(&self, id: NativeObjectId) -> Result<std::fs::File, garami::StorageError> {
        self.repository.open_object(id)
    }

    /// Initializes a new local native object store.
    ///
    /// # Errors
    ///
    /// Returns [`BackendInitError`] when the Garami repository or deterministic
    /// root objects cannot be created.
    pub fn init(store_path: &Path) -> Result<Self, BackendInitError> {
        let repository =
            FileRepository::init(store_path).map_err(|error| BackendInitError(Box::new(error)))?;
        let empty_tree = NativeStoredObject::Tree(NativeTree::default());
        let NativeObjectId::Tree(empty_tree_id) = repository
            .write_object(&empty_tree)
            .map_err(|error| BackendInitError(Box::new(error)))?
        else {
            unreachable!("a tree object always has a tree ID");
        };
        let root_commit = NativeStoredObject::Commit(Box::new(native_root_commit(empty_tree_id)));
        let NativeObjectId::Commit(root_commit_id) = repository
            .write_object(&root_commit)
            .map_err(|error| BackendInitError(Box::new(error)))?
        else {
            unreachable!("a commit object always has a commit ID");
        };
        Ok(Self::from_repository(
            repository,
            root_commit_id,
            empty_tree_id,
        ))
    }

    /// Loads an existing local native object store.
    ///
    /// # Errors
    ///
    /// Returns [`BackendLoadError`] when the repository layout, empty tree, or
    /// deterministic root commit is missing or corrupt.
    pub fn load(store_path: &Path) -> Result<Self, BackendLoadError> {
        let repository =
            FileRepository::open(store_path).map_err(|error| BackendLoadError(Box::new(error)))?;
        let empty_tree = NativeStoredObject::Tree(NativeTree::default());
        let NativeObjectId::Tree(empty_tree_id) = empty_tree.id() else {
            unreachable!("a tree object always has a tree ID");
        };
        repository
            .read_object(NativeObjectId::Tree(empty_tree_id))
            .map_err(|error| BackendLoadError(Box::new(error)))?;
        let root_commit = NativeStoredObject::Commit(Box::new(native_root_commit(empty_tree_id)));
        let NativeObjectId::Commit(root_commit_id) = root_commit.id() else {
            unreachable!("a commit object always has a commit ID");
        };
        repository
            .read_object(NativeObjectId::Commit(root_commit_id))
            .map_err(|error| BackendLoadError(Box::new(error)))?;
        Ok(Self::from_repository(
            repository,
            root_commit_id,
            empty_tree_id,
        ))
    }

    fn from_repository(
        repository: FileRepository,
        root_commit_id: NativeCommitId,
        empty_tree_id: NativeTreeId,
    ) -> Self {
        Self {
            repository,
            root_commit_id: CommitId::from_bytes(root_commit_id.as_bytes()),
            root_change_id: ChangeId::from_bytes(&[0; CHANGE_ID_LENGTH]),
            empty_tree_id: TreeId::from_bytes(empty_tree_id.as_bytes()),
        }
    }
}

/// Returns the additional store factory needed to load native Ukemi backends.
///
/// The returned collection intentionally contains only the commit backend.
/// The normal `jj` factories continue to own the local operation,
/// operation-heads, index, and submodule stores.
#[must_use]
pub fn store_factories() -> StoreFactories {
    let mut factories = StoreFactories::empty();
    factories.add_backend(
        UkemiBackend::name(),
        Box::new(|_settings, store_path| Ok(Box::new(UkemiBackend::load(store_path)?))),
    );
    factories
}

#[async_trait]
impl Backend for UkemiBackend {
    fn name(&self) -> &str {
        Self::name()
    }

    fn commit_id_length(&self) -> usize {
        ID_LENGTH
    }

    fn change_id_length(&self) -> usize {
        CHANGE_ID_LENGTH
    }

    fn root_commit_id(&self) -> &CommitId {
        &self.root_commit_id
    }

    fn root_change_id(&self) -> &ChangeId {
        &self.root_change_id
    }

    fn empty_tree_id(&self) -> &TreeId {
        &self.empty_tree_id
    }

    fn concurrency(&self) -> usize {
        1
    }

    async fn read_file(
        &self,
        _path: &RepoPath,
        id: &FileId,
    ) -> BackendResult<Pin<Box<dyn AsyncRead + Send>>> {
        let native_id = native_file_id(id)?;
        let file = self
            .repository
            .open_file(native_id)
            .map_err(|error| read_object_error(error, id))?;
        Ok(Box::pin(AllowStdIo::new(file)))
    }

    async fn write_file(
        &self,
        _path: &RepoPath,
        contents: &mut (dyn AsyncRead + Send + Unpin),
    ) -> BackendResult<FileId> {
        let mut temporary = NamedTempFile::new_in(self.repository.path()).map_err(other_error)?;
        let mut buffer = vec![0_u8; STREAM_BUFFER_BYTES];
        loop {
            let count = contents.read(&mut buffer).await.map_err(other_error)?;
            if count == 0 {
                break;
            }
            temporary
                .as_file_mut()
                .write_all(&buffer[..count])
                .map_err(other_error)?;
        }
        temporary.as_file_mut().flush().map_err(other_error)?;
        temporary
            .as_file_mut()
            .seek(SeekFrom::Start(0))
            .map_err(other_error)?;
        let id = self
            .repository
            .write_file(temporary.as_file_mut())
            .map_err(|error| write_object_error("file", error))?;
        Ok(FileId::from_bytes(id.as_bytes()))
    }

    async fn read_symlink(&self, _path: &RepoPath, id: &SymlinkId) -> BackendResult<String> {
        let native_id = native_symlink_id(id)?;
        let object = self
            .repository
            .read_object(NativeObjectId::Symlink(native_id))
            .map_err(|error| read_object_error(error, id))?;
        let NativeStoredObject::Symlink(target) = object else {
            return Err(unexpected_object_kind("symlink", object.kind()));
        };
        Ok(target)
    }

    async fn write_symlink(&self, _path: &RepoPath, target: &str) -> BackendResult<SymlinkId> {
        let id = self
            .repository
            .write_symlink(target)
            .map_err(|error| write_object_error("symlink", error))?;
        Ok(SymlinkId::from_bytes(id.as_bytes()))
    }

    async fn read_copy(&self, id: &CopyId) -> BackendResult<CopyHistory> {
        let native_id = native_copy_id(id)?;
        let object = self
            .repository
            .read_object(NativeObjectId::Copy(native_id))
            .map_err(|error| read_object_error(error, id))?;
        let NativeStoredObject::Copy(copy) = object else {
            return Err(unexpected_object_kind("copy", object.kind()));
        };
        jj_copy(copy)
    }

    async fn write_copy(&self, copy: &CopyHistory) -> BackendResult<CopyId> {
        let object = NativeStoredObject::Copy(native_copy(copy)?);
        let NativeObjectId::Copy(id) = self
            .repository
            .write_object(&object)
            .map_err(|error| write_object_error("copy", error))?
        else {
            unreachable!("a copy object always has a copy ID");
        };
        Ok(CopyId::from_bytes(id.as_bytes()))
    }

    async fn get_related_copies(&self, copy_id: &CopyId) -> BackendResult<Vec<RelatedCopy>> {
        let native_id = native_copy_id(copy_id)?;
        let copies = self
            .repository
            .related_copies(native_id)
            .map_err(|error| read_object_error(error, copy_id))?;
        let mut depths = BTreeMap::new();
        let mut ordered = copies
            .iter()
            .map(|(id, history)| {
                let depth = copy_depth(*id, &copies, &mut depths);
                (depth, *id, history.clone())
            })
            .collect::<Vec<_>>();
        ordered.sort_by(|left, right| right.0.cmp(&left.0).then_with(|| left.1.cmp(&right.1)));
        ordered
            .into_iter()
            .map(|(_, id, history)| {
                Ok(RelatedCopy {
                    id: CopyId::from_bytes(id.as_bytes()),
                    history: jj_copy(history)?,
                })
            })
            .collect()
    }

    async fn read_tree(&self, _path: &RepoPath, id: &TreeId) -> BackendResult<Tree> {
        let native_id = native_tree_id(id)?;
        let object = self
            .repository
            .read_object(NativeObjectId::Tree(native_id))
            .map_err(|error| read_object_error(error, id))?;
        let NativeStoredObject::Tree(tree) = object else {
            return Err(unexpected_object_kind("tree", object.kind()));
        };
        jj_tree(&tree)
    }

    async fn write_tree(&self, _path: &RepoPath, contents: &Tree) -> BackendResult<TreeId> {
        let tree = native_tree(contents)?;
        let NativeObjectId::Tree(id) = self
            .repository
            .write_object(&NativeStoredObject::Tree(tree))
            .map_err(|error| write_object_error("tree", error))?
        else {
            unreachable!("a tree object always has a tree ID");
        };
        Ok(TreeId::from_bytes(id.as_bytes()))
    }

    async fn read_commit(&self, id: &CommitId) -> BackendResult<Commit> {
        let native_id = native_commit_id(id)?;
        let object = self
            .repository
            .read_object(NativeObjectId::Commit(native_id))
            .map_err(|error| read_object_error(error, id))?;
        let NativeStoredObject::Commit(commit) = object else {
            return Err(unexpected_object_kind("commit", object.kind()));
        };
        Ok(jj_commit(*commit))
    }

    async fn write_commit(
        &self,
        mut contents: Commit,
        sign_with: Option<&mut SigningFn>,
    ) -> BackendResult<(CommitId, Commit)> {
        assert!(
            contents.secure_sig.is_none(),
            "commit.secure_sig must be unset before backend signing"
        );
        if contents.parents.is_empty() {
            return Err(BackendError::Other(
                "cannot write a non-root commit without parents".into(),
            ));
        }
        let mut native = native_commit(&contents)?;
        if let Some(sign) = sign_with {
            let data = native.signing_bytes().to_vec();
            let signature = sign(&data).map_err(other_error)?;
            native.secure_signature = Some(NativeSecureSignature {
                data: data.clone(),
                signature: signature.clone(),
            });
            contents.secure_sig = Some(SecureSig {
                data,
                sig: signature,
            });
        }
        let NativeObjectId::Commit(id) = self
            .repository
            .write_object(&NativeStoredObject::Commit(Box::new(native)))
            .map_err(|error| write_object_error("commit", error))?
        else {
            unreachable!("a commit object always has a commit ID");
        };
        Ok((CommitId::from_bytes(id.as_bytes()), contents))
    }

    fn get_copy_records(
        &self,
        paths: Option<&[RepoPathBuf]>,
        root: &CommitId,
        head: &CommitId,
    ) -> BackendResult<futures::stream::BoxStream<'_, BackendResult<CopyRecord>>> {
        let traversal = CopyRecordTraversal::new(&self.repository, paths, root, head)?;
        Ok(Box::pin(futures::stream::iter(traversal)))
    }

    fn gc(&self, index: &dyn Index, keep_newer: SystemTime) -> BackendResult<()> {
        let mut roots = vec![NativeObjectId::Commit(native_commit_id(
            &self.root_commit_id,
        )?)];
        let indexed_roots = index
            .all_heads_for_gc()
            .map_err(other_error)?
            .map(|id| native_commit_id(&id).map(NativeObjectId::Commit))
            .collect::<BackendResult<Vec<_>>>()?;
        roots.extend(indexed_roots);
        self.repository
            .gc_reachable_from(roots, keep_newer)
            .map_err(other_error)?;
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct FileIdentity {
    file_id: NativeFileId,
    copy_id: Option<NativeCopyId>,
}

struct CopyRecordTraversal<'repository> {
    repository: &'repository FileRepository,
    commits: BTreeMap<NativeCommitId, NativeCommit>,
    ordered_range: VecDeque<NativeCommitId>,
    selected_paths: Option<BTreeSet<String>>,
    trees: BTreeMap<NativeCommitId, BTreeMap<String, FileIdentity>>,
    copies: BTreeMap<NativeCopyId, NativeCopyHistory>,
    pending: VecDeque<CopyRecord>,
    failed: bool,
}

impl<'repository> CopyRecordTraversal<'repository> {
    fn new(
        repository: &'repository FileRepository,
        paths: Option<&[RepoPathBuf]>,
        root: &CommitId,
        head: &CommitId,
    ) -> BackendResult<Self> {
        let root = native_commit_id(root)?;
        let head = native_commit_id(head)?;
        let mut commits = BTreeMap::new();
        let root_ancestors = collect_ancestors(repository, root, &mut BTreeMap::new())?;
        let head_ancestors = collect_ancestors(repository, head, &mut commits)?;
        let range = head_ancestors
            .difference(&root_ancestors)
            .copied()
            .collect::<BTreeSet<_>>();
        let ordered_range = reverse_topological_order(&range, &commits)?.into();
        let selected_paths = paths.map(|paths| {
            paths
                .iter()
                .map(|path| path.as_internal_file_string().to_owned())
                .collect()
        });
        Ok(Self {
            repository,
            commits,
            ordered_range,
            selected_paths,
            trees: BTreeMap::new(),
            copies: BTreeMap::new(),
            pending: VecDeque::new(),
            failed: false,
        })
    }

    fn records_for_commit(
        &mut self,
        target_commit_id: NativeCommitId,
    ) -> BackendResult<Vec<CopyRecord>> {
        let target_tree = self.tree_for_commit(target_commit_id)?.clone();
        let target_commit = self
            .commits
            .get(&target_commit_id)
            .expect("ordered commits were loaded")
            .clone();
        let parent_trees = target_commit
            .parents
            .iter()
            .map(|id| self.tree_for_commit(*id).cloned())
            .collect::<BackendResult<Vec<_>>>()?;
        let mut records = Vec::new();

        for (target_path, target_file) in target_tree {
            if !self.path_is_selected(&target_path) {
                continue;
            }
            let Some(target_copy_id) = target_file.copy_id else {
                continue;
            };
            if parent_trees.iter().any(|tree| {
                tree.get(&target_path).and_then(|file| file.copy_id) == Some(target_copy_id)
            }) {
                continue;
            }

            let target_history = self.copy(target_copy_id)?.clone();
            if target_history.current_path.as_str() != target_path {
                return Err(invalid_copy_state(format!(
                    "copy {} names path {:?}, but the tree stores it at {target_path:?}",
                    target_copy_id,
                    target_history.current_path.as_str()
                )));
            }
            for source_copy_id in target_history.parents {
                records.push(self.copy_record(
                    target_commit_id,
                    &target_commit.parents,
                    &target_path,
                    source_copy_id,
                )?);
            }
        }

        records.sort_by(|left, right| {
            left.target
                .as_internal_file_string()
                .cmp(right.target.as_internal_file_string())
                .then_with(|| {
                    left.source
                        .as_internal_file_string()
                        .cmp(right.source.as_internal_file_string())
                })
                .then_with(|| {
                    left.source_commit
                        .as_bytes()
                        .cmp(right.source_commit.as_bytes())
                })
        });
        Ok(records)
    }

    fn copy_record(
        &mut self,
        target_commit_id: NativeCommitId,
        target_parents: &[NativeCommitId],
        target_path: &str,
        source_copy_id: NativeCopyId,
    ) -> BackendResult<CopyRecord> {
        let source_history = self.copy(source_copy_id)?.clone();
        let source_path = source_history.current_path.as_str().to_owned();
        let (source_commit, source_file) =
            self.find_source(target_parents, &source_path, source_copy_id)?;
        Ok(CopyRecord {
            target: RepoPathBuf::from_internal_string(target_path).map_err(other_error)?,
            target_commit: CommitId::from_bytes(target_commit_id.as_bytes()),
            source: RepoPathBuf::from_internal_string(source_path).map_err(other_error)?,
            source_file: FileId::from_bytes(source_file.as_bytes()),
            source_commit: CommitId::from_bytes(source_commit.as_bytes()),
        })
    }

    fn find_source(
        &mut self,
        target_parents: &[NativeCommitId],
        source_path: &str,
        source_copy_id: NativeCopyId,
    ) -> BackendResult<(NativeCommitId, NativeFileId)> {
        let mut visited = BTreeSet::new();
        let mut frontier = target_parents.iter().copied().collect::<BTreeSet<_>>();
        while !frontier.is_empty() {
            let mut candidates = Vec::new();
            let mut next = BTreeSet::new();
            for commit_id in frontier {
                if !visited.insert(commit_id) {
                    continue;
                }
                if let Some(file) = self.tree_for_commit(commit_id)?.get(source_path)
                    && file.copy_id == Some(source_copy_id)
                {
                    candidates.push((commit_id, file.file_id));
                }
                let commit = self.commits.get(&commit_id).ok_or_else(|| {
                    invalid_copy_state(format!("commit {commit_id} was not loaded"))
                })?;
                next.extend(
                    commit
                        .parents
                        .iter()
                        .copied()
                        .filter(|parent| !visited.contains(parent)),
                );
            }
            if let Some(first) = candidates.first().copied() {
                if candidates.iter().any(|candidate| candidate.1 != first.1) {
                    return Err(invalid_copy_state(format!(
                        "copy {source_copy_id} has ambiguous source contents at {source_path:?}"
                    )));
                }
                candidates.sort_unstable();
                return Ok(candidates[0]);
            }
            frontier = next;
        }
        Err(invalid_copy_state(format!(
            "copy {source_copy_id} has no source at {source_path:?} in the target commit's ancestors"
        )))
    }

    fn tree_for_commit(
        &mut self,
        commit_id: NativeCommitId,
    ) -> BackendResult<&BTreeMap<String, FileIdentity>> {
        if !self.trees.contains_key(&commit_id) {
            let commit = self
                .commits
                .get(&commit_id)
                .ok_or_else(|| invalid_copy_state(format!("commit {commit_id} was not loaded")))?;
            let Some(root_tree_id) = commit.root_tree.as_resolved().copied() else {
                return Err(invalid_copy_state(format!(
                    "commit {commit_id} has a conflicted root tree"
                )));
            };
            let mut files = BTreeMap::new();
            collect_tree_files(self.repository, root_tree_id, "", &mut files)?;
            self.trees.insert(commit_id, files);
        }
        Ok(self
            .trees
            .get(&commit_id)
            .expect("tree was inserted for the commit"))
    }

    fn copy(&mut self, id: NativeCopyId) -> BackendResult<&NativeCopyHistory> {
        if !self.copies.contains_key(&id) {
            let object = self
                .repository
                .read_object(NativeObjectId::Copy(id))
                .map_err(other_error)?;
            let NativeStoredObject::Copy(history) = object else {
                return Err(unexpected_object_kind("copy", object.kind()));
            };
            self.copies.insert(id, history);
        }
        Ok(self.copies.get(&id).expect("copy history was inserted"))
    }

    fn path_is_selected(&self, target_path: &str) -> bool {
        self.selected_paths
            .as_ref()
            .is_none_or(|paths| paths.contains(target_path))
    }
}

impl Iterator for CopyRecordTraversal<'_> {
    type Item = BackendResult<CopyRecord>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if let Some(record) = self.pending.pop_front() {
                return Some(Ok(record));
            }
            if self.failed {
                return None;
            }
            let commit_id = self.ordered_range.pop_front()?;
            match self.records_for_commit(commit_id) {
                Ok(records) => self.pending.extend(records),
                Err(error) => {
                    self.failed = true;
                    return Some(Err(error));
                }
            }
        }
    }
}

fn collect_ancestors(
    repository: &FileRepository,
    start: NativeCommitId,
    commits: &mut BTreeMap<NativeCommitId, NativeCommit>,
) -> BackendResult<BTreeSet<NativeCommitId>> {
    let mut ancestors = BTreeSet::new();
    let mut pending = vec![start];
    while let Some(id) = pending.pop() {
        if !ancestors.insert(id) {
            continue;
        }
        let commit = if let Some(commit) = commits.get(&id) {
            commit.clone()
        } else {
            let object = repository
                .read_object(NativeObjectId::Commit(id))
                .map_err(other_error)?;
            let NativeStoredObject::Commit(commit) = object else {
                return Err(unexpected_object_kind("commit", object.kind()));
            };
            commits.insert(id, (*commit).clone());
            *commit
        };
        pending.extend(commit.parents);
    }
    Ok(ancestors)
}

fn reverse_topological_order(
    range: &BTreeSet<NativeCommitId>,
    commits: &BTreeMap<NativeCommitId, NativeCommit>,
) -> BackendResult<Vec<NativeCommitId>> {
    let mut child_counts = range
        .iter()
        .copied()
        .map(|id| (id, 0_usize))
        .collect::<BTreeMap<_, _>>();
    for commit_id in range {
        let commit = commits
            .get(commit_id)
            .ok_or_else(|| invalid_copy_state(format!("commit {commit_id} was not loaded")))?;
        for parent in &commit.parents {
            if let Some(count) = child_counts.get_mut(parent) {
                *count += 1;
            }
        }
    }
    let mut ready = child_counts
        .iter()
        .filter_map(|(id, count)| (*count == 0).then_some(*id))
        .collect::<BTreeSet<_>>();
    let mut ordered = Vec::with_capacity(range.len());
    while let Some(commit_id) = ready.pop_first() {
        ordered.push(commit_id);
        let commit = commits.get(&commit_id).expect("ready commits were loaded");
        for parent in &commit.parents {
            let Some(count) = child_counts.get_mut(parent) else {
                continue;
            };
            *count -= 1;
            if *count == 0 {
                ready.insert(*parent);
            }
        }
    }
    if ordered.len() != range.len() {
        return Err(invalid_copy_state(
            "commit graph contains a cycle in the requested range",
        ));
    }
    Ok(ordered)
}

fn collect_tree_files(
    repository: &FileRepository,
    tree_id: NativeTreeId,
    directory: &str,
    files: &mut BTreeMap<String, FileIdentity>,
) -> BackendResult<()> {
    let object = repository
        .read_object(NativeObjectId::Tree(tree_id))
        .map_err(other_error)?;
    let NativeStoredObject::Tree(tree) = object else {
        return Err(unexpected_object_kind("tree", object.kind()));
    };
    for (name, value) in tree.entries() {
        let path = if directory.is_empty() {
            name.clone()
        } else {
            format!("{directory}/{name}")
        };
        match value {
            NativeTreeValue::File { id, copy_id, .. } => {
                files.insert(
                    path,
                    FileIdentity {
                        file_id: *id,
                        copy_id: *copy_id,
                    },
                );
            }
            NativeTreeValue::Tree(id) => collect_tree_files(repository, *id, &path, files)?,
            NativeTreeValue::Symlink(_) | NativeTreeValue::GitSubmodule(_) => {}
        }
    }
    Ok(())
}

fn invalid_copy_state(message: impl Into<String>) -> BackendError {
    other_error(std::io::Error::new(
        std::io::ErrorKind::InvalidData,
        message.into(),
    ))
}

fn native_root_commit(empty_tree_id: NativeTreeId) -> NativeCommit {
    let signature = NativeSignature {
        name: String::new(),
        email: String::new(),
        timestamp: NativeTimestamp {
            millis_since_epoch: 0,
            tz_offset_minutes: 0,
        },
    };
    NativeCommit {
        parents: Vec::new(),
        predecessors: Vec::new(),
        root_tree: NativeMerge::resolved(empty_tree_id),
        conflict_labels: NativeMerge::resolved(String::new()),
        change_id: NativeChangeId::from_bytes_exact([0; CHANGE_ID_LENGTH]),
        description: String::new(),
        author: signature.clone(),
        committer: signature,
        secure_signature: None,
    }
}

fn native_tree(tree: &Tree) -> BackendResult<NativeTree> {
    let entries = tree
        .entries()
        .map(|entry| {
            let name = entry.name().as_internal_str().to_owned();
            let value = match entry.value() {
                TreeValue::File {
                    id,
                    executable,
                    copy_id,
                } => NativeTreeValue::File {
                    id: native_file_id(id)?,
                    executable: *executable,
                    copy_id: if copy_id.as_bytes().is_empty() {
                        None
                    } else {
                        Some(native_copy_id(copy_id)?)
                    },
                },
                TreeValue::Symlink(id) => NativeTreeValue::Symlink(native_symlink_id(id)?),
                TreeValue::Tree(id) => NativeTreeValue::Tree(native_tree_id(id)?),
                TreeValue::GitSubmodule(id) => {
                    NativeTreeValue::GitSubmodule(id.as_bytes().to_vec())
                }
            };
            Ok((name, value))
        })
        .collect::<BackendResult<Vec<_>>>()?;
    NativeTree::from_sorted_entries(entries).map_err(other_error)
}

fn jj_tree(tree: &NativeTree) -> BackendResult<Tree> {
    let entries = tree
        .entries()
        .iter()
        .map(|(name, value)| {
            let name = RepoPathComponentBuf::new(name.clone()).map_err(other_error)?;
            let value = match value {
                NativeTreeValue::File {
                    id,
                    executable,
                    copy_id,
                } => TreeValue::File {
                    id: FileId::from_bytes(id.as_bytes()),
                    executable: *executable,
                    copy_id: copy_id
                        .map_or_else(CopyId::placeholder, |id| CopyId::from_bytes(id.as_bytes())),
                },
                NativeTreeValue::Symlink(id) => {
                    TreeValue::Symlink(SymlinkId::from_bytes(id.as_bytes()))
                }
                NativeTreeValue::Tree(id) => TreeValue::Tree(TreeId::from_bytes(id.as_bytes())),
                NativeTreeValue::GitSubmodule(id) => {
                    TreeValue::GitSubmodule(CommitId::from_bytes(id))
                }
            };
            Ok((name, value))
        })
        .collect::<BackendResult<Vec<_>>>()?;
    Ok(Tree::from_sorted_entries(entries))
}

fn native_commit(commit: &Commit) -> BackendResult<NativeCommit> {
    let root_tree = commit
        .root_tree
        .iter()
        .map(native_tree_id)
        .collect::<BackendResult<Vec<_>>>()?;
    let root_tree = NativeMerge::from_terms(root_tree).map_err(other_error)?;
    let conflict_labels = NativeMerge::from_terms(commit.conflict_labels.iter().cloned().collect())
        .map_err(other_error)?;
    Ok(NativeCommit {
        parents: commit
            .parents
            .iter()
            .map(native_commit_id)
            .collect::<BackendResult<_>>()?,
        predecessors: commit
            .predecessors
            .iter()
            .map(native_commit_id)
            .collect::<BackendResult<_>>()?,
        root_tree,
        conflict_labels,
        change_id: native_change_id(&commit.change_id)?,
        description: commit.description.clone(),
        author: native_signature(&commit.author),
        committer: native_signature(&commit.committer),
        secure_signature: commit
            .secure_sig
            .as_ref()
            .map(|signature| NativeSecureSignature {
                data: signature.data.clone(),
                signature: signature.sig.clone(),
            }),
    })
}

fn jj_commit(commit: NativeCommit) -> Commit {
    Commit {
        parents: commit
            .parents
            .into_iter()
            .map(|id| CommitId::from_bytes(id.as_bytes()))
            .collect(),
        predecessors: commit
            .predecessors
            .into_iter()
            .map(|id| CommitId::from_bytes(id.as_bytes()))
            .collect(),
        root_tree: Merge::from_vec(
            commit
                .root_tree
                .terms()
                .iter()
                .map(|id| TreeId::from_bytes(id.as_bytes()))
                .collect::<Vec<_>>(),
        ),
        conflict_labels: Merge::from_vec(commit.conflict_labels.terms().to_vec()),
        change_id: ChangeId::from_bytes(commit.change_id.as_bytes()),
        description: commit.description,
        author: jj_signature(commit.author),
        committer: jj_signature(commit.committer),
        secure_sig: commit.secure_signature.map(|signature| SecureSig {
            data: signature.data,
            sig: signature.signature,
        }),
    }
}

fn native_copy(copy: &CopyHistory) -> BackendResult<NativeCopyHistory> {
    Ok(NativeCopyHistory {
        current_path: NativeRepoPath::new(copy.current_path.as_internal_file_string())
            .map_err(other_error)?,
        parents: copy
            .parents
            .iter()
            .map(native_copy_id)
            .collect::<BackendResult<_>>()?,
        salt: copy.salt.clone(),
    })
}

fn jj_copy(copy: NativeCopyHistory) -> BackendResult<CopyHistory> {
    Ok(CopyHistory {
        current_path: RepoPathBuf::from_internal_string(copy.current_path.as_str())
            .map_err(other_error)?,
        parents: copy
            .parents
            .into_iter()
            .map(|id| CopyId::from_bytes(id.as_bytes()))
            .collect(),
        salt: copy.salt,
    })
}

fn copy_depth(
    id: NativeCopyId,
    copies: &BTreeMap<NativeCopyId, NativeCopyHistory>,
    depths: &mut BTreeMap<NativeCopyId, usize>,
) -> usize {
    if let Some(depth) = depths.get(&id) {
        return *depth;
    }

    let mut pending = vec![(id, false)];
    let mut visiting = BTreeSet::new();
    while let Some((current, expanded)) = pending.pop() {
        if depths.contains_key(&current) {
            visiting.remove(&current);
            continue;
        }
        if expanded {
            let depth = copies.get(&current).map_or(0, |history| {
                history
                    .parents
                    .iter()
                    .filter_map(|parent| depths.get(parent).copied())
                    .max()
                    .map_or(0, |parent_depth| parent_depth.saturating_add(1))
            });
            depths.insert(current, depth);
            visiting.remove(&current);
            continue;
        }
        if !visiting.insert(current) {
            continue;
        }

        pending.push((current, true));
        if let Some(history) = copies.get(&current) {
            for parent in history.parents.iter().rev() {
                if !depths.contains_key(parent) && !visiting.contains(parent) {
                    pending.push((*parent, false));
                }
            }
        }
    }

    depths.get(&id).copied().unwrap_or_default()
}

fn native_signature(signature: &Signature) -> NativeSignature {
    NativeSignature {
        name: signature.name.clone(),
        email: signature.email.clone(),
        timestamp: NativeTimestamp {
            millis_since_epoch: signature.timestamp.timestamp.0,
            tz_offset_minutes: signature.timestamp.tz_offset,
        },
    }
}

fn jj_signature(signature: NativeSignature) -> Signature {
    Signature {
        name: signature.name,
        email: signature.email,
        timestamp: Timestamp {
            timestamp: MillisSinceEpoch(signature.timestamp.millis_since_epoch),
            tz_offset: signature.timestamp.tz_offset_minutes,
        },
    }
}

fn native_file_id(id: &FileId) -> BackendResult<NativeFileId> {
    NativeFileId::from_bytes(id.as_bytes()).map_err(|_| invalid_hash_length(id, ID_LENGTH))
}

fn native_symlink_id(id: &SymlinkId) -> BackendResult<NativeSymlinkId> {
    NativeSymlinkId::from_bytes(id.as_bytes()).map_err(|_| invalid_hash_length(id, ID_LENGTH))
}

fn native_tree_id(id: &TreeId) -> BackendResult<NativeTreeId> {
    NativeTreeId::from_bytes(id.as_bytes()).map_err(|_| invalid_hash_length(id, ID_LENGTH))
}

fn native_commit_id(id: &CommitId) -> BackendResult<NativeCommitId> {
    NativeCommitId::from_bytes(id.as_bytes()).map_err(|_| invalid_hash_length(id, ID_LENGTH))
}

fn native_copy_id(id: &CopyId) -> BackendResult<NativeCopyId> {
    NativeCopyId::from_bytes(id.as_bytes()).map_err(|_| invalid_hash_length(id, ID_LENGTH))
}

fn native_change_id(id: &ChangeId) -> BackendResult<NativeChangeId> {
    NativeChangeId::from_bytes(id.as_bytes()).map_err(|_| invalid_hash_length(id, CHANGE_ID_LENGTH))
}

fn invalid_hash_length(id: &impl JjObjectId, expected: usize) -> BackendError {
    BackendError::InvalidHashLength {
        expected,
        actual: id.as_bytes().len(),
        object_type: id.object_type(),
        hash: id.hex(),
    }
}

fn read_object_error(error: garami::StorageError, id: &impl JjObjectId) -> BackendError {
    let not_found = matches!(&error, garami::StorageError::ObjectNotFound(_));
    if not_found {
        BackendError::ObjectNotFound {
            object_type: id.object_type(),
            hash: id.hex(),
            source: Box::new(error),
        }
    } else {
        BackendError::ReadObject {
            object_type: id.object_type(),
            hash: id.hex(),
            source: Box::new(error),
        }
    }
}

fn write_object_error(object_type: &'static str, error: garami::StorageError) -> BackendError {
    BackendError::WriteObject {
        object_type,
        source: Box::new(error),
    }
}

fn unexpected_object_kind(expected: &'static str, actual: garami::ObjectKind) -> BackendError {
    other_error(std::io::Error::new(
        std::io::ErrorKind::InvalidData,
        format!("expected {expected} object, decoded {}", actual.as_str()),
    ))
}

fn other_error(error: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> BackendError {
    BackendError::Other(error.into())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::fs;

    use futures::StreamExt as _;
    use futures::executor::block_on;
    use futures::io::Cursor;
    use jj_lib::backend::{
        Backend as _, ChangeId, Commit, CopyHistory, CopyId, CopyRecord, FileId, MillisSinceEpoch,
        Signature, Timestamp, Tree, TreeValue,
    };
    use jj_lib::config::StackedConfig;
    use jj_lib::merge::Merge;
    use jj_lib::object_id::ObjectId as _;
    use jj_lib::repo::BackendInitializer;
    use jj_lib::repo_path::{RepoPath, RepoPathBuf, RepoPathComponentBuf};
    use jj_lib::settings::UserSettings;
    use jj_lib::signing::Signer;
    use jj_lib::workspace::Workspace;

    use super::{NativeCopyHistory, NativeCopyId, NativeRepoPath, UkemiBackend, copy_depth};

    struct CopyFixture {
        _directory: tempfile::TempDir,
        backend: UkemiBackend,
        source_commit: jj_lib::backend::CommitId,
        copy_commit: jj_lib::backend::CommitId,
        rename_commit: jj_lib::backend::CommitId,
        source_file: FileId,
        copied_file: FileId,
    }

    impl CopyFixture {
        fn new() -> Self {
            let directory = tempfile::tempdir().unwrap();
            let backend = UkemiBackend::init(directory.path()).unwrap();
            let source_file = write_file(&backend, b"source");
            let copied_file = write_file(&backend, b"copied");
            let renamed_file = write_file(&backend, b"renamed");

            let source_copy = write_copy(&backend, "source", &[]);
            let source_tree = write_tree(
                &backend,
                &[("source", source_file.clone(), source_copy.clone())],
            );
            let source_commit =
                write_commit(&backend, backend.root_commit_id().clone(), source_tree, 1);

            let copied_copy = write_copy(&backend, "copy", std::slice::from_ref(&source_copy));
            let copy_tree = write_tree(
                &backend,
                &[
                    ("copy", copied_file.clone(), copied_copy.clone()),
                    ("source", source_file.clone(), source_copy),
                ],
            );
            let copy_commit = write_commit(&backend, source_commit.clone(), copy_tree, 2);

            let renamed_copy = write_copy(&backend, "renamed", std::slice::from_ref(&copied_copy));
            let rename_tree = write_tree(
                &backend,
                &[
                    ("renamed", renamed_file, renamed_copy),
                    (
                        "source",
                        source_file.clone(),
                        write_copy(&backend, "source", &[]),
                    ),
                ],
            );
            let rename_commit = write_commit(&backend, copy_commit.clone(), rename_tree, 3);

            Self {
                _directory: directory,
                backend,
                source_commit,
                copy_commit,
                rename_commit,
                source_file,
                copied_file,
            }
        }

        fn records(
            &self,
            paths: Option<&[RepoPathBuf]>,
            root: &jj_lib::backend::CommitId,
            head: &jj_lib::backend::CommitId,
        ) -> Vec<CopyRecord> {
            let stream = self
                .backend
                .get_copy_records(paths, root, head)
                .expect("create copy-record stream");
            block_on(stream.collect::<Vec<_>>())
                .into_iter()
                .collect::<Result<_, _>>()
                .expect("collect copy records")
        }
    }

    fn write_file(backend: &UkemiBackend, contents: &[u8]) -> FileId {
        let mut contents = Cursor::new(contents.to_vec());
        block_on(backend.write_file(RepoPath::root(), &mut contents)).unwrap()
    }

    #[test]
    fn copy_depth_handles_deep_histories_iteratively() {
        const HISTORY_LENGTH: usize = 20_000;

        let path = NativeRepoPath::new("file").unwrap();
        let mut copies = BTreeMap::new();
        let mut parent = None;
        for index in 0..HISTORY_LENGTH {
            let id = native_copy_id(index);
            copies.insert(
                id,
                NativeCopyHistory {
                    current_path: path.clone(),
                    parents: parent.into_iter().collect(),
                    salt: Vec::new(),
                },
            );
            parent = Some(id);
        }

        let mut depths = BTreeMap::new();
        let depth = copy_depth(parent.unwrap(), &copies, &mut depths);
        assert_eq!(depth, HISTORY_LENGTH - 1);
    }

    fn native_copy_id(index: usize) -> NativeCopyId {
        let mut digest = [0; 64];
        digest[..size_of::<usize>()].copy_from_slice(&index.to_le_bytes());
        NativeCopyId::from_digest(digest)
    }

    fn write_copy(backend: &UkemiBackend, path: &str, parents: &[CopyId]) -> CopyId {
        let history = CopyHistory {
            current_path: RepoPathBuf::from_internal_string(path).unwrap(),
            parents: parents.to_vec(),
            salt: Vec::new(),
        };
        block_on(backend.write_copy(&history)).unwrap()
    }

    fn write_tree(
        backend: &UkemiBackend,
        files: &[(&str, FileId, CopyId)],
    ) -> jj_lib::backend::TreeId {
        let entries = files
            .iter()
            .map(|(path, file_id, copy_id)| {
                (
                    RepoPathComponentBuf::new((*path).to_owned()).unwrap(),
                    TreeValue::File {
                        id: file_id.clone(),
                        executable: false,
                        copy_id: copy_id.clone(),
                    },
                )
            })
            .collect::<Vec<_>>();
        block_on(backend.write_tree(RepoPath::root(), &Tree::from_sorted_entries(entries))).unwrap()
    }

    fn write_commit(
        backend: &UkemiBackend,
        parent: jj_lib::backend::CommitId,
        tree: jj_lib::backend::TreeId,
        change: u8,
    ) -> jj_lib::backend::CommitId {
        write_commit_with_parents(backend, vec![parent], tree, change)
    }

    fn write_commit_with_parents(
        backend: &UkemiBackend,
        parents: Vec<jj_lib::backend::CommitId>,
        tree: jj_lib::backend::TreeId,
        change: u8,
    ) -> jj_lib::backend::CommitId {
        let signature = Signature {
            name: "Copy Test".to_owned(),
            email: "copy@example.com".to_owned(),
            timestamp: Timestamp {
                timestamp: MillisSinceEpoch(i64::from(change)),
                tz_offset: 0,
            },
        };
        let commit = Commit {
            parents,
            predecessors: Vec::new(),
            root_tree: Merge::resolved(tree),
            conflict_labels: Merge::resolved(String::new()),
            change_id: ChangeId::from_bytes(&[change; 16]),
            description: format!("copy fixture {change}"),
            author: signature.clone(),
            committer: signature,
            secure_sig: None,
        };
        block_on(backend.write_commit(commit, None)).unwrap().0
    }

    #[test]
    fn copy_records_describe_copy_and_rename_sources() {
        let fixture = CopyFixture::new();

        let copied = fixture.records(None, &fixture.source_commit, &fixture.copy_commit);
        assert_eq!(copied.len(), 1);
        assert_eq!(copied[0].target.as_internal_file_string(), "copy");
        assert_eq!(copied[0].target_commit, fixture.copy_commit);
        assert_eq!(copied[0].source.as_internal_file_string(), "source");
        assert_eq!(copied[0].source_commit, fixture.source_commit);
        assert_eq!(copied[0].source_file, fixture.source_file);

        let renamed = fixture.records(None, &fixture.copy_commit, &fixture.rename_commit);
        assert_eq!(renamed.len(), 1);
        assert_eq!(renamed[0].target.as_internal_file_string(), "renamed");
        assert_eq!(renamed[0].target_commit, fixture.rename_commit);
        assert_eq!(renamed[0].source.as_internal_file_string(), "copy");
        assert_eq!(renamed[0].source_commit, fixture.copy_commit);
        assert_eq!(renamed[0].source_file, fixture.copied_file);
    }

    #[test]
    fn copy_records_filter_by_target_path() {
        let fixture = CopyFixture::new();
        let selected = [RepoPathBuf::from_internal_string("renamed").unwrap()];

        let records = fixture.records(
            Some(&selected),
            &fixture.source_commit,
            &fixture.rename_commit,
        );

        assert_eq!(records.len(), 1);
        assert_eq!(records[0].target.as_internal_file_string(), "renamed");
    }

    #[test]
    fn copy_records_are_reverse_topological_across_commits() {
        let fixture = CopyFixture::new();

        let records = fixture.records(None, &fixture.source_commit, &fixture.rename_commit);

        assert_eq!(records.len(), 2);
        assert_eq!(records[0].target_commit, fixture.rename_commit);
        assert_eq!(records[1].target_commit, fixture.copy_commit);
    }

    #[test]
    fn copy_records_for_empty_range_are_empty() {
        let fixture = CopyFixture::new();

        let records = fixture.records(None, &fixture.rename_commit, &fixture.rename_commit);

        assert!(records.is_empty());
    }

    #[test]
    fn copy_records_reject_ambiguous_merge_sources() {
        let directory = tempfile::tempdir().unwrap();
        let backend = UkemiBackend::init(directory.path()).unwrap();
        let source_copy = write_copy(&backend, "source", &[]);
        let source_tree = write_tree(
            &backend,
            &[("source", write_file(&backend, b"base"), source_copy.clone())],
        );
        let source_commit =
            write_commit(&backend, backend.root_commit_id().clone(), source_tree, 1);
        let left_tree = write_tree(
            &backend,
            &[("source", write_file(&backend, b"left"), source_copy.clone())],
        );
        let left_commit = write_commit(&backend, source_commit.clone(), left_tree, 2);
        let right_tree = write_tree(
            &backend,
            &[(
                "source",
                write_file(&backend, b"right"),
                source_copy.clone(),
            )],
        );
        let right_commit = write_commit(&backend, source_commit.clone(), right_tree, 3);
        let target_copy = write_copy(&backend, "target", std::slice::from_ref(&source_copy));
        let merge_tree = write_tree(
            &backend,
            &[("target", write_file(&backend, b"merged"), target_copy)],
        );
        let merge_commit =
            write_commit_with_parents(&backend, vec![left_commit, right_commit], merge_tree, 4);

        let mut stream = backend
            .get_copy_records(None, &source_commit, &merge_commit)
            .expect("create copy-record stream");
        let result = block_on(stream.next()).expect("stream reports the ambiguous merge");

        let Err(error) = result else {
            panic!("ambiguous merge source should fail closed");
        };
        assert!(error.to_string().contains("ambiguous source contents"));
    }

    #[test]
    fn native_store_has_no_git_or_simple_backend_layout() {
        let directory = tempfile::tempdir().unwrap();
        let backend = UkemiBackend::init(directory.path()).unwrap();

        assert_eq!(backend.name(), "ukemi");
        assert!(!directory.path().join(".git").exists());
        assert!(!directory.path().join("git").exists());
        assert!(!directory.path().join("commits").exists());
        assert!(!directory.path().join("trees").exists());
        assert!(directory.path().join("objects/commit").is_dir());
        assert!(directory.path().join("objects/tree").is_dir());
    }

    #[test]
    fn workspace_initialization_keeps_jj_operation_and_index_stores_local() {
        let directory = tempfile::tempdir().unwrap();
        let settings = UserSettings::from_config(StackedConfig::with_defaults()).unwrap();
        let signer = Signer::from_settings(&settings).unwrap();
        let backend_initializer: &BackendInitializer = &|_settings, store_path| {
            Ok(Box::new(UkemiBackend::init(store_path)?) as Box<dyn jj_lib::backend::Backend>)
        };

        block_on(Workspace::init_with_backend(
            &settings,
            directory.path(),
            backend_initializer,
            signer,
        ))
        .expect("initialize workspace");

        let repository = directory.path().join(".jj/repo");
        assert_eq!(
            fs::read_to_string(repository.join("store/type")).unwrap(),
            "ukemi"
        );
        assert!(repository.join("op_store/type").is_file());
        assert!(repository.join("op_heads/type").is_file());
        assert!(repository.join("index/type").is_file());
        assert!(!repository.join("store/.git").exists());
    }

    #[test]
    fn files_symlinks_and_copies_round_trip_after_reopen() {
        let directory = tempfile::tempdir().unwrap();
        let backend = UkemiBackend::init(directory.path()).unwrap();
        let mut contents = Cursor::new(b"native contents".to_vec());
        let file_id =
            block_on(backend.write_file(RepoPath::root(), &mut contents)).expect("write file");
        let symlink_id =
            block_on(backend.write_symlink(RepoPath::root(), "src/lib.rs")).expect("write symlink");
        let copy = jj_lib::backend::CopyHistory {
            current_path: RepoPathBuf::from_internal_string("src/lib.rs").unwrap(),
            parents: Vec::new(),
            salt: b"incarnation".to_vec(),
        };
        let copy_id = block_on(backend.write_copy(&copy)).expect("write copy");
        drop(backend);

        let backend = UkemiBackend::load(directory.path()).unwrap();
        let mut reader =
            block_on(backend.read_file(RepoPath::root(), &file_id)).expect("read file");
        let mut actual = Vec::new();
        block_on(futures::AsyncReadExt::read_to_end(&mut reader, &mut actual)).unwrap();
        assert_eq!(actual, b"native contents");
        assert_eq!(
            block_on(backend.read_symlink(RepoPath::root(), &symlink_id)).unwrap(),
            "src/lib.rs"
        );
        assert_eq!(block_on(backend.read_copy(&copy_id)).unwrap(), copy);
    }

    #[test]
    fn fetched_object_bytes_install_into_an_independent_backend() {
        let source_directory = tempfile::tempdir().unwrap();
        let source = UkemiBackend::init(source_directory.path()).unwrap();
        let mut contents = Cursor::new(b"fetched contents".to_vec());
        let file_id = block_on(source.write_file(RepoPath::root(), &mut contents)).unwrap();
        let native_id = garami::FileId::from_bytes(file_id.as_bytes()).unwrap();
        let object_id = garami::ObjectId::File(native_id);
        let mut bytes = source.open_object(object_id).unwrap();

        let destination_directory = tempfile::tempdir().unwrap();
        let destination = UkemiBackend::init(destination_directory.path()).unwrap();
        destination.install_object(object_id, &mut bytes).unwrap();
        let mut reader =
            block_on(destination.read_file(RepoPath::root(), &file_id)).expect("read fetched file");
        let mut actual = Vec::new();
        block_on(futures::AsyncReadExt::read_to_end(&mut reader, &mut actual)).unwrap();

        assert_eq!(actual, b"fetched contents");
    }

    #[test]
    fn tree_write_preserves_jj_placeholder_copy_identity() {
        let directory = tempfile::tempdir().unwrap();
        let backend = UkemiBackend::init(directory.path()).unwrap();
        let mut contents = Cursor::new(b"file".to_vec());
        let file_id = block_on(backend.write_file(RepoPath::root(), &mut contents)).unwrap();
        let name = RepoPathComponentBuf::new("file").unwrap();
        let tree = jj_lib::backend::Tree::from_sorted_entries(vec![(
            name,
            TreeValue::File {
                id: file_id,
                executable: false,
                copy_id: jj_lib::backend::CopyId::placeholder(),
            },
        )]);
        let expected_id = jj_lib::content_hash::blake2b_hash(&tree);

        let tree_id = block_on(backend.write_tree(RepoPath::root(), &tree)).unwrap();
        let tree = block_on(backend.read_tree(RepoPath::root(), &tree_id)).unwrap();
        let entry = tree.entries().next().unwrap();
        let TreeValue::File { copy_id, .. } = entry.value() else {
            panic!("expected file");
        };

        assert!(copy_id.as_bytes().is_empty());
        assert_eq!(tree_id.as_bytes(), expected_id.as_slice());
        let native_tree_id = garami::TreeId::from_bytes(tree_id.as_bytes()).unwrap();
        let reachable = backend
            .repository
            .reachable_from([garami::ObjectId::Tree(native_tree_id)])
            .expect("placeholder copy is not an object dependency");
        assert_eq!(reachable.len(), 2);
    }

    #[test]
    fn deterministic_root_objects_survive_reopen() {
        let directory = tempfile::tempdir().unwrap();
        let backend = UkemiBackend::init(directory.path()).unwrap();
        let root_id = backend.root_commit_id().clone();
        let empty_tree_id = backend.empty_tree_id().clone();
        assert_eq!(
            empty_tree_id.hex(),
            "482ae5a29fbe856c7272f2071b8b0f0359ee2d89ff392b8a900643fbd0836eccd067b8bf41909e206c90d45d6e7d8b6686b93ecaee5fe1a9060d87b672101310"
        );
        assert_eq!(
            root_id.hex(),
            "e0bd11de53ab8e7d828975d6a5e7e0075655f150f14a153667d9dc39fe2e9928ad19f0ff389bdadf77b07cc123d28f2e06955f78bc9a828f099cfc91ce37b7a6"
        );
        let root = block_on(backend.read_commit(&root_id)).unwrap();
        assert!(root.parents.is_empty());
        assert_eq!(root.root_tree.as_resolved(), Some(&empty_tree_id));
        assert_eq!(
            root_id.as_bytes(),
            jj_lib::content_hash::blake2b_hash(&root).as_slice()
        );
        drop(backend);

        let backend = UkemiBackend::load(directory.path()).unwrap();
        assert_eq!(backend.root_commit_id(), &root_id);
        assert_eq!(backend.empty_tree_id(), &empty_tree_id);
    }

    #[test]
    fn signed_commits_round_trip_every_backend_field() {
        let directory = tempfile::tempdir().unwrap();
        let backend = UkemiBackend::init(directory.path()).unwrap();
        let signature = Signature {
            name: "A. U. Thor".to_owned(),
            email: "author@example.com".to_owned(),
            timestamp: Timestamp {
                timestamp: MillisSinceEpoch(1_742_000_000_123),
                tz_offset: -420,
            },
        };
        let commit = Commit {
            parents: vec![backend.root_commit_id().clone()],
            predecessors: vec![backend.root_commit_id().clone()],
            root_tree: Merge::resolved(backend.empty_tree_id().clone()),
            conflict_labels: Merge::resolved(String::new()),
            change_id: ChangeId::from_bytes(&[7; 16]),
            description: "native commit".to_owned(),
            author: signature.clone(),
            committer: signature,
            secure_sig: None,
        };
        let mut signed_data = Vec::new();
        let mut signer = |data: &[u8]| {
            signed_data = data.to_vec();
            Ok::<_, jj_lib::signing::SignError>(b"test-signature".to_vec())
        };

        let (id, written) =
            block_on(backend.write_commit(commit, Some(&mut signer))).expect("write commit");
        let read = block_on(backend.read_commit(&id)).expect("read commit");

        assert_eq!(id.as_bytes().len(), 64);
        assert_eq!(read, written);
        assert_eq!(
            id.as_bytes(),
            jj_lib::content_hash::blake2b_hash(&read).as_slice()
        );
        assert_eq!(read.secure_sig.as_ref().unwrap().data, signed_data);
        assert_eq!(
            read.secure_sig.as_ref().unwrap().sig,
            b"test-signature".to_vec()
        );
        let native_id = garami::CommitId::from_bytes(id.as_bytes()).unwrap();
        let reachable = backend
            .repository
            .reachable_from([garami::ObjectId::Commit(native_id)])
            .expect("complete commit closure");
        assert!(reachable.contains(&garami::ObjectId::Commit(native_id)));
    }
}
