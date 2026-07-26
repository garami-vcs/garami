//! Concrete single-node Ashi repository lifecycle and maintenance storage.

use std::collections::{BTreeSet, HashMap};
use std::fs::{self, File, OpenOptions};
use std::io::{Read as _, Seek as _, SeekFrom, Write as _};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use async_trait::async_trait;
use bytes::Bytes;
use garami::protocol::convert::{
    object_id_from_wire, object_id_to_wire, ref_update_from_wire, reference_to_wire,
};
use garami::protocol::v1::ObjectId as WireObjectId;
use garami::{
    FileRepository, ObjectId, RefKind, RepositoryState, StateId, StorageError, Timestamp,
    TransactionError, TransactionRequest,
};
use serde::{Deserialize, Serialize};
use tracing::warn;
use uuid::Uuid;

use crate::{
    AdminError, FetchPlan, MaintenanceReport, ObjectSlice, PushPreparation, PushProposal,
    PushResult, RefSelector, RepositoryAdmin, RepositoryData, RepositoryDescription,
    RepositoryError, RepositoryMaintenance,
};

const METADATA_FILE: &str = "ashi.json";
const REPOSITORY_DIRECTORY: &str = "repository";
const ASHI_BACKUP_MAGIC: &[u8; 8] = b"ASHIBAK1";
const MAX_BACKUP_METADATA_BYTES: usize = 64 * 1024;

/// Hosts durable Garami repositories below one local filesystem root.
#[derive(Clone, Debug)]
pub struct FilesystemStore {
    root: PathBuf,
    gc_grace: Duration,
    pushes: Arc<Mutex<HashMap<PushKey, PushSession>>>,
    fetches: Arc<Mutex<HashMap<FetchKey, usize>>>,
}

impl FilesystemStore {
    /// Creates or opens the Ashi host layout.
    ///
    /// # Errors
    ///
    /// Returns [`AdminError`] when the root is not absolute or its directories cannot be created.
    pub fn open(root: impl Into<PathBuf>, gc_grace: Duration) -> Result<Self, AdminError> {
        let root = root.into();
        if !root.is_absolute() {
            return Err(AdminError::Invalid {
                message: "repository root must be absolute".to_owned(),
            });
        }
        fs::create_dir_all(&root).map_err(|error| storage_error("create host root", error))?;
        for path in [
            root.join("active"),
            root.join("quarantine"),
            root.join("staging"),
        ] {
            fs::create_dir_all(&path)
                .map_err(|error| storage_error("create host layout", error))?;
        }
        sync_directory(&root, "synchronize host layout")?;
        if let Some(parent) = root.parent() {
            sync_directory(parent, "synchronize host root parent")?;
        }
        cleanup_owned_staging(&root.join("staging"))?;
        Ok(Self {
            root,
            gc_grace,
            pushes: Arc::new(Mutex::new(HashMap::new())),
            fetches: Arc::new(Mutex::new(HashMap::new())),
        })
    }

    /// Opens one active Garami repository.
    ///
    /// # Errors
    ///
    /// Returns [`AdminError::NotFound`] when the identity is not active, or a storage error when
    /// the repository is corrupt.
    pub fn repository(&self, repository_id: &str) -> Result<FileRepository, AdminError> {
        validate_repository_id(repository_id)?;
        let path = self.active_path(repository_id);
        if !path.is_dir() {
            return Err(AdminError::NotFound {
                repository_id: repository_id.to_owned(),
            });
        }
        FileRepository::open(path.join(REPOSITORY_DIRECTORY))
            .map_err(|error| storage_message("open Garami repository", error))
    }

    fn active_path(&self, repository_id: &str) -> PathBuf {
        self.root.join("active").join(repository_id)
    }

    fn quarantine_path(&self, repository_id: &str) -> PathBuf {
        self.root.join("quarantine").join(repository_id)
    }

    fn staging_path(&self) -> PathBuf {
        self.root
            .join("staging")
            .join(format!("host-{}", Uuid::new_v4()))
    }

    fn push_staging_path(&self) -> PathBuf {
        self.root
            .join("staging")
            .join(format!("push-{}", Uuid::new_v4()))
    }

    fn inspect_sync(&self, repository_id: &str) -> Result<RepositoryDescription, AdminError> {
        validate_repository_id(repository_id)?;
        let active = self.active_path(repository_id);
        let quarantine = self.quarantine_path(repository_id);
        let (path, quarantined) = if active.is_dir() {
            (active, false)
        } else if quarantine.is_dir() {
            (quarantine, true)
        } else {
            return Err(AdminError::NotFound {
                repository_id: repository_id.to_owned(),
            });
        };
        let metadata = read_metadata(&path)?;
        if metadata.repository_id != repository_id {
            return Err(AdminError::Storage {
                message: "host metadata repository identity does not match its directory"
                    .to_owned(),
            });
        }
        if !quarantined {
            FileRepository::open(path.join(REPOSITORY_DIRECTORY))
                .map_err(|error| storage_message("open Garami repository", error))?;
        }
        Ok(metadata.description(quarantined))
    }

    fn abort_push_sync(&self, key: &PushKey) -> Result<(), RepositoryError> {
        let staging = self
            .pushes
            .lock()
            .map_err(poisoned_repository)?
            .remove(key)
            .map(|session| session.staging);
        let Some(staging) = staging else {
            return Ok(());
        };
        match fs::remove_dir_all(&staging) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(RepositoryError::Storage {
                message: format!("remove aborted push staging directory: {error}"),
            }),
        }
    }
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
struct PushKey {
    repository_id: String,
    request_id: Vec<u8>,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
struct FetchKey {
    repository_id: String,
    state_id: Vec<u8>,
    object_ids: Vec<ObjectId>,
}

#[derive(Debug)]
struct PushSession {
    actor_did: String,
    proposal: PushProposal,
    staging: PathBuf,
    allowed: BTreeSet<ObjectId>,
    completed: BTreeSet<ObjectId>,
}

#[async_trait]
impl RepositoryData for FilesystemStore {
    async fn advertise(
        &self,
        repository_id: &str,
    ) -> Result<crate::RepositoryAdvertisement, RepositoryError> {
        let store = self.clone();
        let repository_id = repository_id.to_owned();
        run_data_blocking(move || {
            let metadata = store
                .inspect_sync(&repository_id)
                .map_err(admin_to_repository)?;
            if metadata.quarantined {
                return Err(RepositoryError::NotFound { repository_id });
            }
            let repository = store
                .repository(&repository_id)
                .map_err(admin_to_repository)?;
            let state = repository.current_state().map_err(repository_storage)?;
            Ok(crate::RepositoryAdvertisement {
                repository_id,
                default_bookmark: metadata.default_bookmark,
                refs: state_refs(&state),
                state_id: Bytes::copy_from_slice(state.id().as_bytes()),
            })
        })
        .await
    }

    async fn fetch(
        &self,
        repository_id: &str,
        expected_state_id: &[u8],
        selected_refs: &[RefSelector],
        known_roots: &[WireObjectId],
    ) -> Result<FetchPlan, RepositoryError> {
        let store = self.clone();
        let repository_id = repository_id.to_owned();
        let expected_state_id = expected_state_id.to_vec();
        let selected_refs = selected_refs.to_vec();
        let known_roots = known_roots.to_vec();
        run_data_blocking(move || {
            let repository = store
                .repository(&repository_id)
                .map_err(admin_to_repository)?;
            let mut fetches = store.fetches.lock().map_err(poisoned_repository)?;
            let state = repository.current_state().map_err(repository_storage)?;
            let state_id = state.id();
            if !expected_state_id.is_empty() && expected_state_id.as_slice() != state_id.as_bytes()
            {
                return Err(RepositoryError::StaleLease {
                    state_id: Bytes::copy_from_slice(state_id.as_bytes()),
                    actual_refs: state_refs(&state),
                });
            }

            let refs = selected_state_refs(&state, &selected_refs)?;
            let roots = refs
                .iter()
                .filter_map(|reference| reference.target.as_ref())
                .map(garami::protocol::convert::ref_target_from_wire)
                .collect::<Result<Vec<_>, _>>()
                .map_err(invalid_wire)?
                .into_iter()
                .flat_map(|target| {
                    target
                        .commit_ids()
                        .copied()
                        .map(ObjectId::Commit)
                        .collect::<Vec<_>>()
                })
                .collect::<Vec<_>>();
            let mut closure = repository
                .reachable_from(roots)
                .map_err(repository_storage)?;

            let known = known_roots
                .iter()
                .map(object_id_from_wire)
                .collect::<Result<Vec<_>, _>>()
                .map_err(invalid_wire)?;
            let mut existing_known = Vec::new();
            for root in known {
                match repository.open_object(root) {
                    Ok(_) => existing_known.push(root),
                    Err(StorageError::ObjectNotFound(_)) => {}
                    Err(error) => return Err(repository_storage(error)),
                }
            }
            if !existing_known.is_empty() {
                let known_closure = repository
                    .reachable_from(existing_known)
                    .map_err(repository_storage)?;
                closure.retain(|id| !known_closure.contains(id));
            }

            let plan = FetchPlan {
                state_id: Bytes::copy_from_slice(state_id.as_bytes()),
                refs,
                object_ids: closure.into_iter().map(object_id_to_wire).collect(),
            };
            let key = fetch_key(&repository_id, &plan)?;
            *fetches.entry(key).or_default() += 1;
            Ok(plan)
        })
        .await
    }

    async fn read_fetch_object(
        &self,
        repository_id: &str,
        plan: &FetchPlan,
        object_id: &WireObjectId,
        offset: u64,
        maximum_bytes: usize,
    ) -> Result<ObjectSlice, RepositoryError> {
        if maximum_bytes == 0 {
            return Err(RepositoryError::Invalid {
                message: "object slice size must be greater than zero".to_owned(),
            });
        }
        let store = self.clone();
        let repository_id = repository_id.to_owned();
        let plan = plan.clone();
        let object_id = object_id.clone();
        run_data_blocking(move || {
            if !plan.object_ids.contains(&object_id) {
                return Err(RepositoryError::Invalid {
                    message: "object is outside this fetch's selected closure".to_owned(),
                });
            }
            let id = object_id_from_wire(&object_id).map_err(invalid_wire)?;
            let repository = store
                .repository(&repository_id)
                .map_err(admin_to_repository)?;
            let mut file = repository.open_object(id).map_err(repository_storage)?;
            let length = file
                .metadata()
                .map_err(|error| RepositoryError::Storage {
                    message: format!("inspect fetched object: {error}"),
                })?
                .len();
            if offset > length {
                return Err(RepositoryError::Invalid {
                    message: format!("object offset {offset} exceeds length {length}"),
                });
            }
            file.seek(SeekFrom::Start(offset))
                .map_err(|error| RepositoryError::Storage {
                    message: format!("seek fetched object: {error}"),
                })?;
            let remaining = length - offset;
            let capacity =
                usize::try_from(remaining.min(maximum_bytes as u64)).unwrap_or(maximum_bytes);
            let mut data = vec![0; capacity];
            file.read_exact(&mut data)
                .map_err(|error| RepositoryError::Storage {
                    message: format!("read fetched object: {error}"),
                })?;
            Ok(ObjectSlice {
                data: Bytes::from(data),
                end: offset + capacity as u64 == length,
            })
        })
        .await
    }

    async fn finish_fetch(&self, repository_id: &str, plan: &FetchPlan) {
        let store = self.clone();
        let repository_id = repository_id.to_owned();
        let plan = plan.clone();
        let _ = run_data_blocking(move || {
            let key = fetch_key(&repository_id, &plan)?;
            let mut fetches = store.fetches.lock().map_err(poisoned_repository)?;
            if let Some(count) = fetches.get_mut(&key) {
                *count -= 1;
                if *count == 0 {
                    fetches.remove(&key);
                }
            }
            Ok(())
        })
        .await;
    }

    async fn begin_push(
        &self,
        actor_did: &str,
        proposal: &PushProposal,
    ) -> Result<PushPreparation, RepositoryError> {
        let store = self.clone();
        let actor_did = actor_did.to_owned();
        let proposal = proposal.clone();
        run_data_blocking(move || {
            validate_repository_id(&proposal.repository_id).map_err(admin_to_repository)?;
            let repository = store
                .repository(&proposal.repository_id)
                .map_err(admin_to_repository)?;
            let state = repository.current_state().map_err(repository_storage)?;
            let expected_state =
                StateId::from_bytes(&proposal.expected_state_id).map_err(invalid_value)?;
            let updates = proposal
                .updates
                .iter()
                .map(ref_update_from_wire)
                .collect::<Result<Vec<_>, _>>()
                .map_err(invalid_wire)?;
            let replay_request = TransactionRequest {
                expected_state,
                request_id: proposal.request_id.to_vec(),
                actor_did: actor_did.clone(),
                committed_at: Timestamp {
                    millis_since_epoch: 0,
                    tz_offset_minutes: 0,
                },
                updates: updates.clone(),
            };
            let replay = repository
                .committed_transaction(&replay_request)
                .map_err(repository_storage)?;
            if expected_state != state.id() && replay.is_none() {
                return Err(stale_result(&state, &proposal));
            }
            for update in &updates {
                if replay.is_none() && state.target(update.kind, &update.name) != update.expected {
                    return Err(stale_result(&state, &proposal));
                }
                if !update.target.is_pushable() {
                    return Err(RepositoryError::Invalid {
                        message: format!(
                            "v1 cannot publish conflicted {:?} {}",
                            update.kind, update.name
                        ),
                    });
                }
            }

            let key = push_key(&proposal);
            let mut pushes = store.pushes.lock().map_err(poisoned_repository)?;
            if let Some(existing) = pushes.get(&key) {
                if existing.actor_did != actor_did || existing.proposal != proposal {
                    return Err(RepositoryError::Invalid {
                        message: "push request ID was reused with different content".to_owned(),
                    });
                }
                return Ok(PushPreparation {
                    missing_objects: existing
                        .allowed
                        .difference(&existing.completed)
                        .copied()
                        .map(object_id_to_wire)
                        .collect(),
                });
            }

            let mut allowed = BTreeSet::new();
            if replay.is_none() {
                let roots = updates
                    .iter()
                    .flat_map(|update| update.target.commit_ids())
                    .copied()
                    .map(ObjectId::Commit);
                allowed = repository
                    .missing_dependencies(roots)
                    .map_err(repository_storage)?;
            }
            let staging = store.push_staging_path();
            fs::create_dir(&staging).map_err(|error| RepositoryError::Storage {
                message: format!("create push staging directory: {error}"),
            })?;
            let missing_objects = allowed.iter().copied().map(object_id_to_wire).collect();
            pushes.insert(
                key,
                PushSession {
                    actor_did,
                    proposal,
                    staging,
                    allowed,
                    completed: BTreeSet::new(),
                },
            );
            Ok(PushPreparation { missing_objects })
        })
        .await
    }

    async fn stage_object_chunk(
        &self,
        repository_id: &str,
        request_id: &[u8],
        object_id: &WireObjectId,
        offset: u64,
        data: Bytes,
        _end: bool,
    ) -> Result<(), RepositoryError> {
        let store = self.clone();
        let key = PushKey {
            repository_id: repository_id.to_owned(),
            request_id: request_id.to_vec(),
        };
        let object_id = object_id.clone();
        run_data_blocking(move || {
            let id = object_id_from_wire(&object_id).map_err(invalid_wire)?;
            let pushes = store.pushes.lock().map_err(poisoned_repository)?;
            let session = pushes.get(&key).ok_or_else(|| RepositoryError::Invalid {
                message: "push session was not started".to_owned(),
            })?;
            if !session.allowed.contains(&id) || session.completed.contains(&id) {
                return Err(RepositoryError::Invalid {
                    message: "object was not requested for this push".to_owned(),
                });
            }
            let path = staged_object_path(&session.staging, id);
            let mut file = OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(false)
                .open(&path)
                .map_err(|error| RepositoryError::Storage {
                    message: format!("open staged object: {error}"),
                })?;
            let actual = file
                .metadata()
                .map_err(|error| RepositoryError::Storage {
                    message: format!("inspect staged object: {error}"),
                })?
                .len();
            if offset > actual {
                return Err(RepositoryError::Invalid {
                    message: format!("object offset {offset} skips past {actual} staged bytes"),
                });
            }
            let overlap =
                usize::try_from((actual - offset).min(data.len() as u64)).unwrap_or(data.len());
            if overlap > 0 {
                file.seek(SeekFrom::Start(offset))
                    .map_err(|error| RepositoryError::Storage {
                        message: format!("seek staged object retry: {error}"),
                    })?;
                let mut existing = vec![0; overlap];
                file.read_exact(&mut existing)
                    .map_err(|error| RepositoryError::Storage {
                        message: format!("read staged object retry: {error}"),
                    })?;
                if existing != data[..overlap] {
                    return Err(RepositoryError::Invalid {
                        message: "retried object chunk differs from staged bytes".to_owned(),
                    });
                }
            }
            file.seek(SeekFrom::End(0))
                .map_err(|error| RepositoryError::Storage {
                    message: format!("seek staged object end: {error}"),
                })?;
            file.write_all(&data[overlap..])
                .map_err(|error| RepositoryError::Storage {
                    message: format!("write staged object: {error}"),
                })?;
            file.sync_data().map_err(|error| RepositoryError::Storage {
                message: format!("synchronize staged object: {error}"),
            })
        })
        .await
    }

    async fn finish_staged_object(
        &self,
        repository_id: &str,
        request_id: &[u8],
        object_id: &WireObjectId,
    ) -> Result<PushPreparation, RepositoryError> {
        let store = self.clone();
        let key = PushKey {
            repository_id: repository_id.to_owned(),
            request_id: request_id.to_vec(),
        };
        let object_id = object_id.clone();
        run_data_blocking(move || {
            let id = object_id_from_wire(&object_id).map_err(invalid_wire)?;
            let repository = store
                .repository(&key.repository_id)
                .map_err(admin_to_repository)?;
            let mut pushes = store.pushes.lock().map_err(poisoned_repository)?;
            let session = pushes
                .get_mut(&key)
                .ok_or_else(|| RepositoryError::Invalid {
                    message: "push session was not started".to_owned(),
                })?;
            if !session.allowed.contains(&id) {
                return Err(RepositoryError::Invalid {
                    message: "object was not requested for this push".to_owned(),
                });
            }
            if !session.completed.contains(&id) {
                let path = staged_object_path(&session.staging, id);
                let mut input = File::open(&path).map_err(|error| RepositoryError::Storage {
                    message: format!("open complete staged object: {error}"),
                })?;
                repository
                    .install_stream(id, &mut input)
                    .map_err(repository_storage)?;
                fs::remove_file(&path).map_err(|error| RepositoryError::Storage {
                    message: format!("remove installed staging file: {error}"),
                })?;
                session.completed.insert(id);
            }

            let mut missing = Vec::new();
            for dependency in repository.dependencies(id).map_err(repository_storage)? {
                match repository.open_object(dependency) {
                    Ok(_) => {}
                    Err(StorageError::ObjectNotFound(_)) => {
                        session.allowed.insert(dependency);
                        if !session.completed.contains(&dependency) {
                            missing.push(object_id_to_wire(dependency));
                        }
                    }
                    Err(error) => return Err(repository_storage(error)),
                }
            }
            Ok(PushPreparation {
                missing_objects: missing,
            })
        })
        .await
    }

    async fn abort_push(
        &self,
        repository_id: &str,
        request_id: &[u8],
    ) -> Result<(), RepositoryError> {
        validate_repository_id(repository_id).map_err(admin_to_repository)?;
        let store = self.clone();
        let key = PushKey {
            repository_id: repository_id.to_owned(),
            request_id: request_id.to_vec(),
        };
        run_data_blocking(move || store.abort_push_sync(&key)).await
    }

    async fn finish_push(
        &self,
        actor_did: &str,
        proposal: PushProposal,
    ) -> Result<PushResult, RepositoryError> {
        let store = self.clone();
        let actor_did = actor_did.to_owned();
        run_data_blocking(move || {
            let key = push_key(&proposal);
            let repository = store
                .repository(&proposal.repository_id)
                .map_err(admin_to_repository)?;
            let mut pushes = store.pushes.lock().map_err(poisoned_repository)?;
            let session = pushes.get(&key).ok_or_else(|| RepositoryError::Invalid {
                message: "push session was not started".to_owned(),
            })?;
            if session.actor_did != actor_did || session.proposal != proposal {
                return Err(RepositoryError::Invalid {
                    message: "push identity or payload changed during the stream".to_owned(),
                });
            }
            if !session.allowed.is_subset(&session.completed) {
                return Err(RepositoryError::Invalid {
                    message: "push finished before every requested object arrived".to_owned(),
                });
            }
            let staging = session.staging.clone();
            let updates = proposal
                .updates
                .iter()
                .map(ref_update_from_wire)
                .collect::<Result<Vec<_>, _>>()
                .map_err(invalid_wire)?;
            let expected_state =
                StateId::from_bytes(&proposal.expected_state_id).map_err(invalid_value)?;
            let now = std::time::SystemTime::now()
                .duration_since(std::time::SystemTime::UNIX_EPOCH)
                .map_err(|error| RepositoryError::Storage {
                    message: format!("read system clock: {error}"),
                })?;
            let millis_since_epoch =
                i64::try_from(now.as_millis()).map_err(|_| RepositoryError::Storage {
                    message: "system clock exceeds the timestamp representation".to_owned(),
                })?;
            let request = TransactionRequest {
                expected_state,
                request_id: proposal.request_id.to_vec(),
                actor_did,
                committed_at: Timestamp {
                    millis_since_epoch,
                    tz_offset_minutes: 0,
                },
                updates,
            };
            let result = match repository.apply_transaction(&request) {
                Ok(result) => result,
                Err(StorageError::Transaction(error))
                    if matches!(
                        *error,
                        TransactionError::StaleState { .. } | TransactionError::StaleRef { .. }
                    ) =>
                {
                    let state = repository.current_state().map_err(repository_storage)?;
                    return Err(stale_result(&state, &proposal));
                }
                Err(error) => return Err(repository_storage(error)),
            };
            pushes.remove(&key);
            if let Err(error) = fs::remove_dir_all(&staging) {
                if error.kind() != std::io::ErrorKind::NotFound {
                    warn!(
                        path = %staging.display(),
                        %error,
                        "committed push staging cleanup failed"
                    );
                }
            }
            Ok(PushResult {
                state_id: Bytes::copy_from_slice(result.state_id.as_bytes()),
                actual_refs: relevant_refs(&result.state, &proposal),
                committed: true,
            })
        })
        .await
    }
}

#[async_trait]
impl RepositoryAdmin for FilesystemStore {
    async fn ready(&self) -> Result<(), AdminError> {
        let root = self.root.clone();
        run_blocking(move || {
            let probe = root
                .join("staging")
                .join(format!("readiness-{}", Uuid::new_v4()));
            let mut file = OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&probe)
                .map_err(|error| unavailable_error("create readiness probe", error))?;
            file.write_all(b"ready\n")
                .and_then(|()| file.sync_all())
                .map_err(|error| unavailable_error("synchronize readiness probe", error))?;
            fs::remove_file(&probe)
                .map_err(|error| unavailable_error("remove readiness probe", error))
        })
        .await
    }

    async fn create(
        &self,
        repository_id: &str,
        default_bookmark: &str,
    ) -> Result<RepositoryDescription, AdminError> {
        validate_repository_id(repository_id)?;
        validate_bookmark(default_bookmark)?;
        let store = self.clone();
        let repository_id = repository_id.to_owned();
        let default_bookmark = default_bookmark.to_owned();
        run_blocking(move || {
            if store.active_path(&repository_id).exists()
                || store.quarantine_path(&repository_id).exists()
            {
                return Err(AdminError::AlreadyExists {
                    repository_id: repository_id.clone(),
                });
            }
            let staging = store.staging_path();
            fs::create_dir(&staging)
                .map_err(|error| storage_error("create repository staging directory", error))?;
            let result = (|| {
                FileRepository::init(staging.join(REPOSITORY_DIRECTORY))
                    .map_err(|error| storage_message("initialize Garami repository", error))?;
                let metadata = HostMetadata {
                    repository_id: repository_id.clone(),
                    default_bookmark: default_bookmark.clone(),
                };
                write_metadata(&staging, &metadata)?;
                durable_rename(
                    &staging,
                    &store.active_path(&repository_id),
                    "publish repository",
                )?;
                Ok(metadata.description(false))
            })();
            if result.is_err() {
                let _ = fs::remove_dir_all(&staging);
            }
            result
        })
        .await
    }

    async fn inspect(&self, repository_id: &str) -> Result<RepositoryDescription, AdminError> {
        let store = self.clone();
        let repository_id = repository_id.to_owned();
        run_blocking(move || store.inspect_sync(&repository_id)).await
    }

    async fn set_default_bookmark(
        &self,
        repository_id: &str,
        default_bookmark: &str,
    ) -> Result<RepositoryDescription, AdminError> {
        validate_repository_id(repository_id)?;
        validate_bookmark(default_bookmark)?;
        let store = self.clone();
        let repository_id = repository_id.to_owned();
        let default_bookmark = default_bookmark.to_owned();
        run_blocking(move || {
            let path = store.active_path(&repository_id);
            if !path.is_dir() {
                return Err(AdminError::NotFound {
                    repository_id: repository_id.clone(),
                });
            }
            let mut metadata = read_metadata(&path)?;
            metadata.default_bookmark = default_bookmark;
            write_metadata(&path, &metadata)?;
            Ok(metadata.description(false))
        })
        .await
    }

    async fn quarantine(&self, repository_id: &str) -> Result<(), AdminError> {
        validate_repository_id(repository_id)?;
        let store = self.clone();
        let repository_id = repository_id.to_owned();
        run_blocking(move || {
            let active = store.active_path(&repository_id);
            if !active.is_dir() {
                return Err(AdminError::NotFound {
                    repository_id: repository_id.clone(),
                });
            }
            let quarantine = store.quarantine_path(&repository_id);
            if quarantine.exists() {
                return Err(AdminError::AlreadyExists {
                    repository_id: repository_id.clone(),
                });
            }
            durable_rename(&active, &quarantine, "quarantine repository")
        })
        .await
    }

    async fn restore(&self, repository_id: &str) -> Result<RepositoryDescription, AdminError> {
        validate_repository_id(repository_id)?;
        let store = self.clone();
        let repository_id = repository_id.to_owned();
        run_blocking(move || {
            let quarantine = store.quarantine_path(&repository_id);
            if !quarantine.is_dir() {
                return Err(AdminError::NotFound {
                    repository_id: repository_id.clone(),
                });
            }
            let active = store.active_path(&repository_id);
            if active.exists() {
                return Err(AdminError::AlreadyExists {
                    repository_id: repository_id.clone(),
                });
            }
            durable_rename(&quarantine, &active, "restore repository")?;
            store.inspect_sync(&repository_id)
        })
        .await
    }
}

#[async_trait]
impl RepositoryMaintenance for FilesystemStore {
    async fn fsck(&self, repository_id: &str) -> Result<MaintenanceReport, AdminError> {
        let repository = self.repository(repository_id)?;
        run_blocking(move || {
            let report = repository
                .fsck()
                .map_err(|error| storage_message("check repository", error))?;
            if let Some(issue) = report.issues.first() {
                return Err(AdminError::Storage {
                    message: format!(
                        "fsck found {} issue(s); first at {}: {}",
                        report.issues.len(),
                        issue.path.display(),
                        issue.message
                    ),
                });
            }
            Ok(MaintenanceReport {
                inspected_objects: (report.objects_checked + report.states_checked) as u64,
                changed_objects: 0,
            })
        })
        .await
    }

    async fn gc(&self, repository_id: &str) -> Result<MaintenanceReport, AdminError> {
        let store = self.clone();
        let repository_id = repository_id.to_owned();
        let grace = self.gc_grace;
        run_blocking(move || {
            let repository = store.repository(&repository_id)?;
            let pushes = store.pushes.lock().map_err(|_| AdminError::Storage {
                message: "push pin lock was poisoned".to_owned(),
            })?;
            if pushes.keys().any(|key| key.repository_id == repository_id) {
                return Ok(MaintenanceReport {
                    inspected_objects: 0,
                    changed_objects: 0,
                });
            }
            let fetches = store.fetches.lock().map_err(|_| AdminError::Storage {
                message: "fetch pin lock was poisoned".to_owned(),
            })?;
            let state = repository
                .current_state()
                .map_err(|error| storage_message("read repository state for collection", error))?;
            let published = state
                .bookmarks
                .values()
                .chain(state.tags.values())
                .flat_map(|target| target.commit_ids().copied())
                .map(ObjectId::Commit);
            let pinned = fetches
                .keys()
                .filter(|key| key.repository_id == repository_id)
                .flat_map(|key| key.object_ids.iter().copied())
                .collect::<Vec<_>>();
            let cutoff = SystemTime::now()
                .checked_sub(grace)
                .unwrap_or(SystemTime::UNIX_EPOCH);
            let report = repository
                .gc_reachable_from(published.chain(pinned), cutoff)
                .map_err(|error| storage_message("collect repository", error))?;
            Ok(MaintenanceReport {
                inspected_objects: (report.reachable + report.young_unreachable + report.removed)
                    as u64,
                changed_objects: report.removed as u64,
            })
        })
        .await
    }

    async fn backup(&self, repository_id: &str, destination: &Path) -> Result<(), AdminError> {
        let store = self.clone();
        let repository_id = repository_id.to_owned();
        let destination = destination.to_owned();
        run_blocking(move || {
            let repository = store.repository(&repository_id)?;
            let metadata = read_metadata(&store.active_path(&repository_id))?;
            let metadata = serde_json::to_vec(&metadata)
                .map_err(|error| storage_message("encode backup metadata", error))?;
            if metadata.len() > MAX_BACKUP_METADATA_BYTES {
                return Err(AdminError::Storage {
                    message: "backup metadata exceeds its size limit".to_owned(),
                });
            }
            let metadata_length =
                u64::try_from(metadata.len()).map_err(|_| AdminError::Storage {
                    message: "backup metadata length does not fit the archive".to_owned(),
                })?;
            let mut output = OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&destination)
                .map_err(|error| storage_error("create backup archive", error))?;
            let result = output
                .write_all(ASHI_BACKUP_MAGIC)
                .and_then(|()| output.write_all(&metadata_length.to_le_bytes()))
                .and_then(|()| output.write_all(&metadata))
                .map_err(|error| storage_error("write backup metadata", error))
                .and_then(|()| {
                    repository
                        .export_archive(&mut output)
                        .map_err(|error| storage_message("export backup archive", error))
                })
                .and_then(|_| {
                    output
                        .sync_all()
                        .map_err(|error| storage_error("synchronize backup archive", error))
                });
            if result.is_err() {
                let _ = fs::remove_file(&destination);
            }
            result
        })
        .await
    }

    async fn restore_backup(&self, source: &Path, repository_id: &str) -> Result<(), AdminError> {
        validate_repository_id(repository_id)?;
        let store = self.clone();
        let source = source.to_owned();
        let repository_id = repository_id.to_owned();
        run_blocking(move || {
            if store.active_path(&repository_id).exists()
                || store.quarantine_path(&repository_id).exists()
            {
                return Err(AdminError::AlreadyExists {
                    repository_id: repository_id.clone(),
                });
            }
            let mut input =
                File::open(source).map_err(|error| storage_error("open backup archive", error))?;
            let mut magic = [0; ASHI_BACKUP_MAGIC.len()];
            input
                .read_exact(&mut magic)
                .map_err(|error| storage_error("read backup header", error))?;
            if &magic != ASHI_BACKUP_MAGIC {
                return Err(AdminError::Invalid {
                    message: "backup archive has an unsupported Ashi header".to_owned(),
                });
            }
            let mut length = [0; size_of::<u64>()];
            input
                .read_exact(&mut length)
                .map_err(|error| storage_error("read backup metadata length", error))?;
            let length =
                usize::try_from(u64::from_le_bytes(length)).map_err(|_| AdminError::Invalid {
                    message: "backup metadata length does not fit this platform".to_owned(),
                })?;
            if length > MAX_BACKUP_METADATA_BYTES {
                return Err(AdminError::Invalid {
                    message: "backup metadata exceeds its size limit".to_owned(),
                });
            }
            let mut metadata = vec![0; length];
            input
                .read_exact(&mut metadata)
                .map_err(|error| storage_error("read backup metadata", error))?;
            let metadata: HostMetadata = serde_json::from_slice(&metadata)
                .map_err(|error| storage_message("decode backup metadata", error))?;
            validate_bookmark(&metadata.default_bookmark)?;
            let staging = store.staging_path();
            fs::create_dir(&staging)
                .map_err(|error| storage_error("create restore staging directory", error))?;
            let result = (|| {
                let repository = FileRepository::init(staging.join(REPOSITORY_DIRECTORY))
                    .map_err(|error| storage_message("initialize restore repository", error))?;
                repository
                    .restore_archive(&mut input)
                    .map_err(|error| storage_message("restore backup archive", error))?;
                let metadata = HostMetadata {
                    repository_id: repository_id.clone(),
                    default_bookmark: metadata.default_bookmark,
                };
                write_metadata(&staging, &metadata)?;
                durable_rename(
                    &staging,
                    &store.active_path(&repository_id),
                    "publish restored repository",
                )
            })();
            if result.is_err() {
                let _ = fs::remove_dir_all(&staging);
            }
            result
        })
        .await
    }
}

fn state_refs(state: &RepositoryState) -> Vec<garami::protocol::v1::Ref> {
    state
        .bookmarks
        .iter()
        .map(|(name, target)| reference_to_wire(RefKind::Bookmark, name, target))
        .chain(
            state
                .tags
                .iter()
                .map(|(name, target)| reference_to_wire(RefKind::Tag, name, target)),
        )
        .collect()
}

fn selected_state_refs(
    state: &RepositoryState,
    selected: &[RefSelector],
) -> Result<Vec<garami::protocol::v1::Ref>, RepositoryError> {
    if selected.is_empty() {
        return Ok(state_refs(state));
    }
    selected
        .iter()
        .map(|selector| {
            let kind = match garami::protocol::v1::RefKind::try_from(selector.kind) {
                Ok(garami::protocol::v1::RefKind::Bookmark) => RefKind::Bookmark,
                Ok(garami::protocol::v1::RefKind::Tag) => RefKind::Tag,
                Ok(garami::protocol::v1::RefKind::Unspecified) | Err(_) => {
                    return Err(RepositoryError::Invalid {
                        message: format!("invalid ref kind {}", selector.kind),
                    });
                }
            };
            let name = garami::RefName::new(selector.name.clone()).map_err(invalid_value)?;
            let target = match kind {
                RefKind::Bookmark => state.bookmarks.get(&name),
                RefKind::Tag => state.tags.get(&name),
            }
            .ok_or_else(|| RepositoryError::Invalid {
                message: format!("selected {kind:?} {name} does not exist"),
            })?;
            Ok(reference_to_wire(kind, &name, target))
        })
        .collect()
}

fn relevant_refs(
    state: &RepositoryState,
    proposal: &PushProposal,
) -> Vec<garami::protocol::v1::Ref> {
    proposal
        .updates
        .iter()
        .filter_map(|update| {
            let update = ref_update_from_wire(update).ok()?;
            Some(reference_to_wire(
                update.kind,
                &update.name,
                &state.target(update.kind, &update.name),
            ))
        })
        .collect()
}

fn stale_result(state: &RepositoryState, proposal: &PushProposal) -> RepositoryError {
    RepositoryError::StaleLease {
        state_id: Bytes::copy_from_slice(state.id().as_bytes()),
        actual_refs: relevant_refs(state, proposal),
    }
}

fn push_key(proposal: &PushProposal) -> PushKey {
    PushKey {
        repository_id: proposal.repository_id.clone(),
        request_id: proposal.request_id.to_vec(),
    }
}

fn fetch_key(repository_id: &str, plan: &FetchPlan) -> Result<FetchKey, RepositoryError> {
    let object_ids = plan
        .object_ids
        .iter()
        .map(object_id_from_wire)
        .collect::<Result<Vec<_>, _>>()
        .map_err(invalid_wire)?;
    Ok(FetchKey {
        repository_id: repository_id.to_owned(),
        state_id: plan.state_id.to_vec(),
        object_ids,
    })
}

fn staged_object_path(staging: &Path, id: ObjectId) -> PathBuf {
    staging.join(format!("{}-{}", id.kind().as_str(), id.hex()))
}

async fn run_data_blocking<T>(
    operation: impl FnOnce() -> Result<T, RepositoryError> + Send + 'static,
) -> Result<T, RepositoryError>
where
    T: Send + 'static,
{
    tokio::task::spawn_blocking(operation)
        .await
        .map_err(|error| RepositoryError::Storage {
            message: format!("blocking repository task failed: {error}"),
        })?
}

fn admin_to_repository(error: AdminError) -> RepositoryError {
    match error {
        AdminError::NotFound { repository_id } => RepositoryError::NotFound { repository_id },
        other => RepositoryError::Storage {
            message: other.to_string(),
        },
    }
}

#[expect(
    clippy::needless_pass_by_value,
    reason = "map_err adapter consumes StorageError"
)]
fn repository_storage(error: StorageError) -> RepositoryError {
    RepositoryError::Storage {
        message: error.to_string(),
    }
}

fn invalid_wire(error: impl std::fmt::Display) -> RepositoryError {
    RepositoryError::Invalid {
        message: error.to_string(),
    }
}

fn invalid_value(error: impl std::fmt::Display) -> RepositoryError {
    RepositoryError::Invalid {
        message: error.to_string(),
    }
}

fn poisoned_repository<T>(_: std::sync::PoisonError<T>) -> RepositoryError {
    RepositoryError::Storage {
        message: "push session lock was poisoned".to_owned(),
    }
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct HostMetadata {
    repository_id: String,
    default_bookmark: String,
}

impl HostMetadata {
    fn description(&self, quarantined: bool) -> RepositoryDescription {
        RepositoryDescription {
            repository_id: self.repository_id.clone(),
            default_bookmark: self.default_bookmark.clone(),
            quarantined,
        }
    }
}

fn read_metadata(path: &Path) -> Result<HostMetadata, AdminError> {
    let mut bytes = Vec::new();
    File::open(path.join(METADATA_FILE))
        .and_then(|mut file| file.read_to_end(&mut bytes))
        .map_err(|error| storage_error("read host metadata", error))?;
    serde_json::from_slice(&bytes).map_err(|error| storage_message("decode host metadata", error))
}

fn write_metadata(path: &Path, metadata: &HostMetadata) -> Result<(), AdminError> {
    let temporary = path.join(format!(".{METADATA_FILE}.{}.tmp", Uuid::new_v4()));
    let bytes = serde_json::to_vec(metadata)
        .map_err(|error| storage_message("encode host metadata", error))?;
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&temporary)
        .map_err(|error| storage_error("create host metadata", error))?;
    let result = file
        .write_all(&bytes)
        .and_then(|()| file.sync_all())
        .and_then(|()| fs::rename(&temporary, path.join(METADATA_FILE)))
        .map_err(|error| storage_error("publish host metadata", error));
    let result = result.and_then(|()| sync_directory(path, "synchronize host metadata"));
    if result.is_err() {
        let _ = fs::remove_file(temporary);
    }
    result
}

fn durable_rename(
    source: &Path,
    destination: &Path,
    operation: &'static str,
) -> Result<(), AdminError> {
    fs::rename(source, destination).map_err(|error| storage_error(operation, error))?;
    let destination_parent = destination.parent().ok_or_else(|| AdminError::Storage {
        message: format!("{operation}: destination has no parent directory"),
    })?;
    sync_directory(destination_parent, operation)?;
    if let Some(source_parent) = source.parent()
        && source_parent != destination_parent
    {
        sync_directory(source_parent, operation)?;
    }
    Ok(())
}

fn sync_directory(path: &Path, operation: &'static str) -> Result<(), AdminError> {
    File::open(path)
        .and_then(|directory| directory.sync_all())
        .map_err(|error| storage_error(operation, error))
}

fn cleanup_owned_staging(staging: &Path) -> Result<(), AdminError> {
    let entries =
        fs::read_dir(staging).map_err(|error| storage_error("scan host staging", error))?;
    for entry in entries {
        let entry = entry.map_err(|error| storage_error("read host staging entry", error))?;
        let file_type = entry
            .file_type()
            .map_err(|error| storage_error("inspect host staging entry", error))?;
        if !file_type.is_dir() || !is_owned_staging_name(&entry.file_name()) {
            continue;
        }
        fs::remove_dir_all(entry.path())
            .map_err(|error| storage_error("remove abandoned host staging directory", error))?;
    }
    Ok(())
}

fn is_owned_staging_name(name: &std::ffi::OsStr) -> bool {
    let Some(name) = name.to_str() else {
        return false;
    };
    ["push-", "host-"].into_iter().any(|prefix| {
        name.strip_prefix(prefix)
            .is_some_and(|suffix| Uuid::parse_str(suffix).is_ok())
    })
}

fn validate_repository_id(repository_id: &str) -> Result<(), AdminError> {
    if repository_id.starts_with("did:")
        && repository_id.len() <= 255
        && !repository_id.contains(['/', '\\', '\0'])
    {
        return Ok(());
    }
    Err(AdminError::Invalid {
        message: "repository identity must be a DID without path separators".to_owned(),
    })
}

fn validate_bookmark(bookmark: &str) -> Result<(), AdminError> {
    if !bookmark.is_empty() && !bookmark.contains(['/', '\0']) {
        return Ok(());
    }
    Err(AdminError::Invalid {
        message: "default bookmark is invalid".to_owned(),
    })
}

async fn run_blocking<T>(
    operation: impl FnOnce() -> Result<T, AdminError> + Send + 'static,
) -> Result<T, AdminError>
where
    T: Send + 'static,
{
    tokio::task::spawn_blocking(operation)
        .await
        .map_err(|error| AdminError::Storage {
            message: format!("blocking repository task failed: {error}"),
        })?
}

#[expect(
    clippy::needless_pass_by_value,
    reason = "map_err adapter consumes the I/O error"
)]
fn storage_error(operation: &str, error: std::io::Error) -> AdminError {
    AdminError::Storage {
        message: format!("{operation}: {error}"),
    }
}

#[expect(
    clippy::needless_pass_by_value,
    reason = "map_err adapter consumes the I/O error"
)]
fn unavailable_error(operation: &str, error: std::io::Error) -> AdminError {
    AdminError::Unavailable {
        message: format!("{operation}: {error}"),
    }
}

fn storage_message(operation: &str, error: impl std::fmt::Display) -> AdminError {
    AdminError::Storage {
        message: format!("{operation}: {error}"),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;

    use garami::protocol::convert::{object_id_from_wire, ref_target_to_wire};
    use garami::protocol::v1::RefUpdate as WireRefUpdate;
    use garami::{Commit, Merge, NativeChangeId, RefTarget, Signature, StoredObject, Tree};

    use super::*;

    #[tokio::test]
    async fn lifecycle_is_quarantined_and_recoverable() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let store =
            FilesystemStore::open(directory.path().to_owned(), Duration::ZERO).expect("open host");

        let created = store
            .create("did:plc:repo", "trunk")
            .await
            .expect("create repository");
        assert_eq!(created.default_bookmark, "trunk");
        store
            .set_default_bookmark("did:plc:repo", "main")
            .await
            .expect("change default");
        store.quarantine("did:plc:repo").await.expect("quarantine");
        assert!(
            store
                .inspect("did:plc:repo")
                .await
                .expect("inspect quarantine")
                .quarantined
        );
        let restored = store.restore("did:plc:repo").await.expect("restore");
        assert_eq!(restored.default_bookmark, "main");
        assert!(!restored.quarantined);
        assert!(
            store
                .fsck("did:plc:repo")
                .await
                .expect("fsck")
                .inspected_objects
                > 0
        );
    }

    #[tokio::test]
    async fn backup_restores_into_a_new_repository_identity() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let store =
            FilesystemStore::open(directory.path().to_owned(), Duration::ZERO).expect("open host");
        store
            .create("did:plc:source", "trunk")
            .await
            .expect("create source");
        let archive = directory.path().join("backup.garami");
        store
            .backup("did:plc:source", &archive)
            .await
            .expect("backup");

        store
            .restore_backup(&archive, "did:plc:restored")
            .await
            .expect("restore backup");

        let restored = store
            .inspect("did:plc:restored")
            .await
            .expect("inspect restored");
        assert_eq!(restored.repository_id, "did:plc:restored");
        assert_eq!(restored.default_bookmark, "trunk");
        store
            .fsck("did:plc:restored")
            .await
            .expect("restored repository is clean");
    }

    #[test]
    fn opening_store_removes_only_owned_abandoned_staging_directories() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let staging = directory.path().join("staging");
        fs::create_dir_all(&staging).expect("create staging root");
        let abandoned_push = staging.join(format!("push-{}", Uuid::new_v4()));
        let abandoned_host = staging.join(format!("host-{}", Uuid::new_v4()));
        let unrelated = staging.join("operator-notes");
        for path in [&abandoned_push, &abandoned_host, &unrelated] {
            fs::create_dir(path).expect("create staging entry");
            fs::write(path.join("body"), b"staged").expect("write staging entry");
        }

        FilesystemStore::open(directory.path().to_owned(), Duration::ZERO).expect("open host");

        assert!(!abandoned_push.exists());
        assert!(!abandoned_host.exists());
        assert!(unrelated.is_dir());
    }

    #[tokio::test]
    async fn active_push_blocks_zero_grace_gc_until_abort() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let store =
            FilesystemStore::open(directory.path().to_owned(), Duration::ZERO).expect("open host");
        store
            .create("did:plc:target", "main")
            .await
            .expect("create target");
        let source_directory = tempfile::tempdir().expect("source directory");
        let source = FileRepository::init(source_directory.path()).expect("source repository");
        let commit_id = publishable_graph(&source);
        let advertisement = store
            .advertise("did:plc:target")
            .await
            .expect("advertise target");
        let proposal = PushProposal {
            repository_id: "did:plc:target".to_owned(),
            request_id: Bytes::from_static(b"gc-race"),
            expected_state_id: advertisement.state_id,
            updates: vec![WireRefUpdate {
                kind: garami::protocol::v1::RefKind::Bookmark as i32,
                name: "main".to_owned(),
                expected: Some(ref_target_to_wire(&RefTarget::absent())),
                target: Some(ref_target_to_wire(&RefTarget::normal(commit_id))),
            }],
        };
        let preparation = store
            .begin_push("did:plc:actor", &proposal)
            .await
            .expect("begin push");
        let commit_wire = preparation
            .missing_objects
            .into_iter()
            .find(|wire| {
                object_id_from_wire(wire).is_ok_and(|id| id == ObjectId::Commit(commit_id))
            })
            .expect("missing commit");
        let mut body = Vec::new();
        source
            .open_object(ObjectId::Commit(commit_id))
            .expect("source commit")
            .read_to_end(&mut body)
            .expect("read source commit");
        store
            .stage_object_chunk(
                "did:plc:target",
                b"gc-race",
                &commit_wire,
                0,
                Bytes::from(body),
                true,
            )
            .await
            .expect("stage commit");
        let dependencies = store
            .finish_staged_object("did:plc:target", b"gc-race", &commit_wire)
            .await
            .expect("install commit and discover missing tree");
        assert!(!dependencies.missing_objects.is_empty());
        let key = push_key(&proposal);
        let staging = store
            .pushes
            .lock()
            .expect("push lock")
            .get(&key)
            .expect("active push")
            .staging
            .clone();

        let report = store
            .gc("did:plc:target")
            .await
            .expect("active push prevents collection");

        assert_eq!(report.changed_objects, 0);
        store
            .repository("did:plc:target")
            .expect("target repository")
            .open_object(ObjectId::Commit(commit_id))
            .expect("installed active-push object survives GC");

        store
            .abort_push("did:plc:target", b"gc-race")
            .await
            .expect("abort push");
        assert!(!staging.exists());
        store
            .abort_push("did:plc:target", b"gc-race")
            .await
            .expect("repeated abort is harmless");
        let report = store
            .gc("did:plc:target")
            .await
            .expect("collect after abort");
        assert_eq!(report.changed_objects, 1);
    }

    #[tokio::test]
    async fn iterative_push_publishes_and_fetches_a_verified_closure() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let store =
            FilesystemStore::open(directory.path().to_owned(), Duration::ZERO).expect("open host");
        store
            .create("did:plc:target", "main")
            .await
            .expect("create target");
        let source_directory = tempfile::tempdir().expect("source directory");
        let source = FileRepository::init(source_directory.path()).expect("source repository");
        let commit_id = publishable_graph(&source);
        let result = push_graph(&store, &source, commit_id).await;

        let plan = store
            .fetch("did:plc:target", &result.state_id, &[], &[])
            .await
            .expect("prepare fetch");
        assert_eq!(plan.object_ids.len(), 2);
        for object_id in &plan.object_ids {
            let slice = store
                .read_fetch_object("did:plc:target", &plan, object_id, 0, 1024 * 1024)
                .await
                .expect("read reachable object");
            assert!(slice.end);
            assert!(!slice.data.is_empty());
        }
        let delete = PushProposal {
            repository_id: "did:plc:target".to_owned(),
            request_id: Bytes::from_static(b"push-delete"),
            expected_state_id: plan.state_id.clone(),
            updates: vec![WireRefUpdate {
                kind: garami::protocol::v1::RefKind::Bookmark as i32,
                name: "main".to_owned(),
                expected: Some(ref_target_to_wire(&RefTarget::normal(commit_id))),
                target: Some(ref_target_to_wire(&RefTarget::absent())),
            }],
        };
        assert!(
            store
                .begin_push("did:plc:actor", &delete)
                .await
                .expect("begin delete")
                .missing_objects
                .is_empty()
        );
        store
            .finish_push("did:plc:actor", delete)
            .await
            .expect("publish delete");
        let pinned_gc = store.gc("did:plc:target").await.expect("collect with pin");
        assert_eq!(pinned_gc.changed_objects, 0);
        store
            .read_fetch_object("did:plc:target", &plan, &plan.object_ids[0], 0, 1024 * 1024)
            .await
            .expect("active fetch remains readable after ref deletion");
        store.finish_fetch("did:plc:target", &plan).await;
        let released_gc = store
            .gc("did:plc:target")
            .await
            .expect("collect released closure");
        assert_eq!(released_gc.changed_objects, 2);
    }

    async fn push_graph(
        store: &FilesystemStore,
        source: &FileRepository,
        commit_id: garami::CommitId,
    ) -> PushResult {
        let advertisement = store
            .advertise("did:plc:target")
            .await
            .expect("advertise target");
        let proposal = PushProposal {
            repository_id: "did:plc:target".to_owned(),
            request_id: Bytes::from_static(b"push-1"),
            expected_state_id: advertisement.state_id,
            updates: vec![WireRefUpdate {
                kind: garami::protocol::v1::RefKind::Bookmark as i32,
                name: "main".to_owned(),
                expected: Some(ref_target_to_wire(&RefTarget::absent())),
                target: Some(ref_target_to_wire(&RefTarget::normal(commit_id))),
            }],
        };
        let mut missing = VecDeque::from(
            store
                .begin_push("did:plc:actor", &proposal)
                .await
                .expect("begin push")
                .missing_objects,
        );
        while let Some(wire_id) = missing.pop_front() {
            let id = object_id_from_wire(&wire_id).expect("valid object ID");
            let mut body = Vec::new();
            source
                .open_object(id)
                .expect("source object")
                .read_to_end(&mut body)
                .expect("read source object");
            store
                .stage_object_chunk(
                    "did:plc:target",
                    b"push-1",
                    &wire_id,
                    0,
                    Bytes::from(body),
                    true,
                )
                .await
                .expect("stage object");
            missing.extend(
                store
                    .finish_staged_object("did:plc:target", b"push-1", &wire_id)
                    .await
                    .expect("discover dependencies")
                    .missing_objects,
            );
        }
        let result = store
            .finish_push("did:plc:actor", proposal.clone())
            .await
            .expect("publish push");
        assert!(result.committed);
        assert!(
            store
                .begin_push("did:plc:actor", &proposal)
                .await
                .expect("begin idempotent replay")
                .missing_objects
                .is_empty()
        );
        let replay = store
            .finish_push("did:plc:actor", proposal)
            .await
            .expect("finish idempotent replay");
        assert!(replay.committed);
        assert_eq!(replay.state_id, result.state_id);
        result
    }

    fn publishable_graph(repository: &FileRepository) -> garami::CommitId {
        let ObjectId::Tree(tree_id) = repository
            .write_object(&StoredObject::Tree(Tree::default()))
            .expect("store tree")
        else {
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
        let commit = Commit {
            parents: Vec::new(),
            predecessors: Vec::new(),
            root_tree: Merge::resolved(tree_id),
            conflict_labels: Merge::resolved(String::new()),
            change_id: NativeChangeId::from_bytes_exact([1; 16]),
            description: String::new(),
            author: signature.clone(),
            committer: signature,
            secure_signature: None,
        };
        let ObjectId::Commit(commit_id) = repository
            .write_object(&StoredObject::Commit(Box::new(commit)))
            .expect("store commit")
        else {
            unreachable!()
        };
        commit_id
    }
}
