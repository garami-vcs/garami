//! In-memory native repository used by protocol and backend tests.

use std::collections::{BTreeMap, BTreeSet};
use std::error::Error;
use std::fmt;
use std::sync::{Arc, Mutex};

use crate::Timestamp;
use crate::graph::reachable_from_targets;
use crate::object::{CopyHistory, CopyId, ObjectId, StoredObject};
use crate::state::{
    RepositoryState, StateId, TransactionError, TransactionRequest, TransactionResult,
};

/// A concrete in-memory native object and shared-ref repository.
///
/// Clones share the same synchronized data. It is intended for deterministic tests and in-process
/// protocol harnesses, not durable storage.
#[derive(Clone, Debug)]
pub struct InMemoryRepository {
    data: Arc<Mutex<MemoryData>>,
}

#[derive(Debug)]
struct MemoryData {
    objects: BTreeMap<ObjectId, StoredObject>,
    states: BTreeMap<StateId, RepositoryState>,
    head: StateId,
}

impl InMemoryRepository {
    /// Creates an empty repository with a deterministic genesis state.
    #[must_use]
    pub fn new() -> Self {
        let genesis = genesis_state();
        let head = genesis.id();
        Self {
            data: Arc::new(Mutex::new(MemoryData {
                objects: BTreeMap::new(),
                states: BTreeMap::from([(head, genesis)]),
                head,
            })),
        }
    }

    /// Stores an immutable object and returns its semantic ID.
    ///
    /// Repeating a write of the same value is harmless.
    ///
    /// # Errors
    ///
    /// Returns [`MemoryError`] when a commit violates the native commit contract or the repository
    /// lock is poisoned.
    pub fn put_object(&self, object: StoredObject) -> Result<ObjectId, MemoryError> {
        if let StoredObject::Commit(commit) = &object {
            commit
                .validate()
                .map_err(|error| MemoryError::InvalidObject(error.to_string()))?;
        }
        let id = object.id();
        let mut data = self.lock()?;
        data.objects.entry(id).or_insert(object);
        Ok(id)
    }

    /// Reads an immutable object.
    ///
    /// # Errors
    ///
    /// Returns [`MemoryError::ObjectNotFound`] when `id` is absent.
    pub fn read_object(&self, id: ObjectId) -> Result<StoredObject, MemoryError> {
        self.lock()?
            .objects
            .get(&id)
            .cloned()
            .ok_or(MemoryError::ObjectNotFound(id))
    }

    /// Returns the current published state ID.
    ///
    /// # Errors
    ///
    /// Returns [`MemoryError`] if the repository lock is poisoned.
    pub fn head_id(&self) -> Result<StateId, MemoryError> {
        Ok(self.lock()?.head)
    }

    /// Returns the current complete published state.
    ///
    /// # Errors
    ///
    /// Returns [`MemoryError`] if the repository lock is poisoned.
    pub fn current_state(&self) -> Result<RepositoryState, MemoryError> {
        let data = self.lock()?;
        data.states
            .get(&data.head)
            .cloned()
            .ok_or(MemoryError::CorruptHead(data.head))
    }

    /// Atomically applies a shared-reference transaction.
    ///
    /// The method performs idempotency lookup before lease validation, so retrying an already
    /// committed request with the same payload succeeds even though its expected state is now old.
    ///
    /// # Errors
    ///
    /// Returns [`MemoryError`] for stale leases, conflicting idempotency reuse, missing reachable
    /// objects, invalid targets, or a poisoned repository lock.
    pub fn apply_transaction(
        &self,
        request: &TransactionRequest,
    ) -> Result<TransactionResult, MemoryError> {
        let mut data = self.lock()?;
        if let Some((state_id, state)) = find_request(&data, &request.request_id)? {
            if state.request_digest != request.digest() {
                return Err(MemoryError::IdempotencyConflict);
            }
            return Ok(TransactionResult {
                state_id,
                state,
                replayed: true,
            });
        }

        let current = data
            .states
            .get(&data.head)
            .cloned()
            .ok_or(MemoryError::CorruptHead(data.head))?;
        let next = current.apply(request)?;
        let targets = next.bookmarks.values().chain(next.tags.values()).cloned();
        reachable_from_targets(targets, |id| {
            data.objects
                .get(&id)
                .cloned()
                .ok_or(MemoryError::ObjectNotFound(id))
        })?;

        let state_id = next.id();
        data.states.insert(state_id, next.clone());
        data.head = state_id;
        Ok(TransactionResult {
            state_id,
            state: next,
            replayed: false,
        })
    }

    /// Returns every object reachable from the current published refs.
    ///
    /// # Errors
    ///
    /// Returns [`MemoryError`] when a referenced object is missing.
    pub fn reachable_objects(&self) -> Result<BTreeSet<ObjectId>, MemoryError> {
        let data = self.lock()?;
        let state = data
            .states
            .get(&data.head)
            .ok_or(MemoryError::CorruptHead(data.head))?;
        let targets = state.bookmarks.values().chain(state.tags.values()).cloned();
        reachable_from_targets(targets, |id| {
            data.objects
                .get(&id)
                .cloned()
                .ok_or(MemoryError::ObjectNotFound(id))
        })
    }

    /// Scans copy objects and returns histories related by parent or child edges.
    ///
    /// # Errors
    ///
    /// Returns [`MemoryError::ObjectNotFound`] when `id` is absent.
    pub fn related_copies(&self, id: CopyId) -> Result<BTreeMap<CopyId, CopyHistory>, MemoryError> {
        let data = self.lock()?;
        let copies = data
            .objects
            .iter()
            .filter_map(|(id, object)| match (id, object) {
                (ObjectId::Copy(id), StoredObject::Copy(copy)) => Some((*id, copy.clone())),
                _ => None,
            })
            .collect::<BTreeMap<_, _>>();
        if !copies.contains_key(&id) {
            return Err(MemoryError::ObjectNotFound(ObjectId::Copy(id)));
        }
        Ok(related_copy_closure(id, &copies))
    }

    fn lock(&self) -> Result<std::sync::MutexGuard<'_, MemoryData>, MemoryError> {
        self.data.lock().map_err(|_| MemoryError::Poisoned)
    }
}

impl Default for InMemoryRepository {
    fn default() -> Self {
        Self::new()
    }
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

fn find_request(
    data: &MemoryData,
    request_id: &[u8],
) -> Result<Option<(StateId, RepositoryState)>, MemoryError> {
    let mut next = Some(data.head);
    while let Some(id) = next {
        let state = data.states.get(&id).ok_or(MemoryError::CorruptHead(id))?;
        if state.request_id == request_id {
            return Ok(Some((id, state.clone())));
        }
        next = state.parent;
    }
    Ok(None)
}

pub(crate) fn related_copy_closure(
    root: CopyId,
    copies: &BTreeMap<CopyId, CopyHistory>,
) -> BTreeMap<CopyId, CopyHistory> {
    let mut related = BTreeSet::from([root]);
    loop {
        let before = related.len();
        for (id, copy) in copies {
            if related.contains(id) || copy.parents.iter().any(|parent| related.contains(parent)) {
                related.insert(*id);
                related.extend(copy.parents.iter().copied());
            }
        }
        if related.len() == before {
            break;
        }
    }
    related
        .into_iter()
        .filter_map(|id| copies.get(&id).cloned().map(|copy| (id, copy)))
        .collect()
}

/// Reports an in-memory repository operation failure.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum MemoryError {
    /// A referenced object was absent.
    ObjectNotFound(ObjectId),
    /// The same request ID was reused with a different payload.
    IdempotencyConflict,
    /// An object violated its semantic contract.
    InvalidObject(String),
    /// A shared-reference transition failed.
    Transaction(Box<TransactionError>),
    /// A thread panicked while holding the repository lock.
    Poisoned,
    /// The in-memory state chain referenced an absent snapshot.
    CorruptHead(StateId),
}

impl fmt::Display for MemoryError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ObjectNotFound(id) => {
                write!(
                    formatter,
                    "{} object {} not found",
                    id.kind().as_str(),
                    id.hex()
                )
            }
            Self::IdempotencyConflict => {
                formatter.write_str("request ID was already used with a different payload")
            }
            Self::InvalidObject(message) => write!(formatter, "invalid object: {message}"),
            Self::Transaction(error) => error.fmt(formatter),
            Self::Poisoned => formatter.write_str("in-memory repository lock is poisoned"),
            Self::CorruptHead(id) => {
                write!(formatter, "in-memory repository state {id} is missing")
            }
        }
    }
}

impl Error for MemoryError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Transaction(error) => Some(error),
            _ => None,
        }
    }
}

impl From<TransactionError> for MemoryError {
    fn from(error: TransactionError) -> Self {
        Self::Transaction(Box::new(error))
    }
}

#[cfg(test)]
mod tests {
    use super::{InMemoryRepository, MemoryError};
    use crate::{
        Commit, Merge, NativeChangeId, ObjectId, RefKind, RefName, RefTarget, RefUpdate, Signature,
        StoredObject, Timestamp, TransactionRequest, Tree,
    };

    fn publishable_graph(repository: &InMemoryRepository) -> crate::CommitId {
        let tree = StoredObject::Tree(Tree::default());
        let ObjectId::Tree(tree_id) = repository.put_object(tree).expect("store tree") else {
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
        let ObjectId::Commit(commit_id) = repository.put_object(commit).expect("store commit")
        else {
            unreachable!()
        };
        commit_id
    }

    #[test]
    fn transaction_publishes_complete_graph_and_replays_idempotently() {
        let repository = InMemoryRepository::new();
        let commit_id = publishable_graph(&repository);
        let request = TransactionRequest {
            expected_state: repository.head_id().expect("head"),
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
        let replay = repository.apply_transaction(&request).expect("replay");

        assert!(!first.replayed);
        assert!(replay.replayed);
        assert_eq!(first.state_id, replay.state_id);
        assert_eq!(repository.reachable_objects().expect("walk").len(), 2);
    }

    #[test]
    fn transaction_fails_closed_when_a_commit_is_missing() {
        let repository = InMemoryRepository::new();
        let request = TransactionRequest {
            expected_state: repository.head_id().expect("head"),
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
                target: RefTarget::normal(crate::CommitId::from_digest([9; 64])),
            }],
        };

        assert!(matches!(
            repository.apply_transaction(&request),
            Err(MemoryError::ObjectNotFound(_))
        ));
        assert_eq!(
            repository.current_state().expect("state").bookmarks.len(),
            0
        );
    }
}
