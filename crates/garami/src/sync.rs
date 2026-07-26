//! Sans-I/O synchronization state machines.
//!
//! These machines own protocol ordering and validation without depending on Tonic, Tokio, sockets,
//! or generated wire messages. A transport adapter asks for the next action, performs I/O, and
//! feeds the result back into the machine.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::error::Error;
use std::fmt;

use crate::{
    ObjectId, RefKind, RefName, RefTarget, StateId, TransactionRequest, TransactionResult,
};

/// One published reference selected for fetch.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SelectedRef {
    /// Reference namespace.
    pub kind: RefKind,
    /// Reference name.
    pub name: RefName,
    /// Complete target, including any conflict terms.
    pub target: RefTarget,
}

/// The next effect requested by [`FetchMachine`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum FetchAction {
    /// Send the complete bytes for one reachable object.
    SendObject(ObjectId),
    /// Finish the stream with the captured state and selected refs.
    Complete {
        /// Captured state.
        state_id: StateId,
        /// Selected published references.
        refs: Vec<SelectedRef>,
    },
    /// The stream has already completed.
    Done,
}

/// A deterministic fetch stream plan.
#[derive(Clone, Debug)]
pub struct FetchMachine {
    state_id: StateId,
    refs: Vec<SelectedRef>,
    pending: VecDeque<ObjectId>,
    awaiting: Option<ObjectId>,
    complete_emitted: bool,
}

impl FetchMachine {
    /// Creates a fetch machine from a captured, verified object closure.
    ///
    /// `known_objects` is the closure the peer already proved it has, not merely untrusted IDs
    /// supplied by the peer. Known objects are subtracted before any send action is emitted.
    #[must_use]
    pub fn new(
        state_id: StateId,
        refs: Vec<SelectedRef>,
        reachable_objects: &BTreeSet<ObjectId>,
        known_objects: &BTreeSet<ObjectId>,
    ) -> Self {
        let pending = reachable_objects
            .difference(known_objects)
            .copied()
            .collect();
        Self {
            state_id,
            refs,
            pending,
            awaiting: None,
            complete_emitted: false,
        }
    }

    /// Returns the next transport action.
    ///
    /// Repeated calls return the same object until [`Self::object_sent`] acknowledges it.
    #[must_use]
    pub fn next_action(&mut self) -> FetchAction {
        if let Some(id) = self.awaiting {
            return FetchAction::SendObject(id);
        }
        if let Some(id) = self.pending.pop_front() {
            self.awaiting = Some(id);
            return FetchAction::SendObject(id);
        }
        if !self.complete_emitted {
            self.complete_emitted = true;
            return FetchAction::Complete {
                state_id: self.state_id,
                refs: self.refs.clone(),
            };
        }
        FetchAction::Done
    }

    /// Acknowledges successful transport of the current object.
    ///
    /// # Errors
    ///
    /// Returns [`SyncError`] if no object was requested or `id` is out of order.
    pub fn object_sent(&mut self, id: ObjectId) -> Result<(), SyncError> {
        match self.awaiting {
            Some(expected) if expected == id => {
                self.awaiting = None;
                Ok(())
            }
            Some(expected) => Err(SyncError::OutOfOrderObject {
                expected: Box::new(expected),
                actual: Box::new(id),
            }),
            None => Err(SyncError::UnexpectedObject(id)),
        }
    }
}

/// The next effect requested by [`PushMachine`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PushAction {
    /// Ask the peer to upload these missing objects.
    NeedObjects(Vec<ObjectId>),
    /// Atomically commit the validated shared-ref transaction.
    Commit(TransactionRequest),
    /// Return the committed result to the peer.
    Complete(TransactionResult),
    /// The stream has already completed.
    Done,
}

/// A deterministic push negotiation and commit machine.
#[derive(Clone, Debug)]
pub struct PushMachine {
    request: TransactionRequest,
    missing: BTreeSet<ObjectId>,
    announced_missing: BTreeSet<ObjectId>,
    commit_emitted: bool,
    result: Option<TransactionResult>,
    complete_emitted: bool,
}

impl PushMachine {
    /// Creates a push machine with the first known missing-object set.
    #[must_use]
    pub fn new(
        request: TransactionRequest,
        required_objects: &BTreeSet<ObjectId>,
        present_objects: &BTreeSet<ObjectId>,
    ) -> Self {
        let missing = required_objects
            .difference(present_objects)
            .copied()
            .collect();
        Self {
            request,
            missing,
            announced_missing: BTreeSet::new(),
            commit_emitted: false,
            result: None,
            complete_emitted: false,
        }
    }

    /// Adds dependencies discovered while validating an uploaded tree, commit, or copy object.
    pub fn require_objects(&mut self, objects: impl IntoIterator<Item = ObjectId>) {
        if self.result.is_some() {
            return;
        }
        self.missing.extend(objects);
    }

    /// Returns the next transport or repository action.
    #[must_use]
    pub fn next_action(&mut self) -> PushAction {
        if let Some(result) = &self.result {
            if self.complete_emitted {
                return PushAction::Done;
            }
            self.complete_emitted = true;
            return PushAction::Complete(result.clone());
        }
        let unannounced = self
            .missing
            .difference(&self.announced_missing)
            .copied()
            .collect::<Vec<_>>();
        if !unannounced.is_empty() {
            self.announced_missing.extend(unannounced.iter().copied());
            return PushAction::NeedObjects(unannounced);
        }
        if self.missing.is_empty() && !self.commit_emitted {
            self.commit_emitted = true;
            return PushAction::Commit(self.request.clone());
        }
        PushAction::Done
    }

    /// Acknowledges a verified uploaded object.
    ///
    /// # Errors
    ///
    /// Returns [`SyncError`] when the object was not requested or commit already began.
    pub fn object_received(&mut self, id: ObjectId) -> Result<(), SyncError> {
        if self.commit_emitted || self.result.is_some() {
            return Err(SyncError::ObjectAfterCommit(id));
        }
        if !self.missing.remove(&id) {
            return Err(SyncError::UnexpectedObject(id));
        }
        self.announced_missing.remove(&id);
        Ok(())
    }

    /// Supplies the atomic repository result requested by [`PushAction::Commit`].
    ///
    /// # Errors
    ///
    /// Returns [`SyncError`] when commit was not requested, objects remain missing, or a result was
    /// already supplied.
    pub fn committed(&mut self, result: TransactionResult) -> Result<(), SyncError> {
        if !self.commit_emitted || !self.missing.is_empty() || self.result.is_some() {
            return Err(SyncError::UnexpectedCommitResult);
        }
        self.result = Some(result);
        Ok(())
    }

    /// Returns the still-missing objects.
    #[must_use]
    pub fn missing_objects(&self) -> &BTreeSet<ObjectId> {
        &self.missing
    }
}

/// Selects requested refs from complete bookmark and tag maps.
#[must_use]
pub fn select_refs(
    bookmarks: &BTreeMap<RefName, RefTarget>,
    tags: &BTreeMap<RefName, RefTarget>,
    requested: &BTreeSet<(RefKind, RefName)>,
) -> Vec<SelectedRef> {
    requested
        .iter()
        .map(|(kind, name)| {
            let refs = match kind {
                RefKind::Bookmark => bookmarks,
                RefKind::Tag => tags,
            };
            SelectedRef {
                kind: *kind,
                name: name.clone(),
                target: refs.get(name).cloned().unwrap_or_default(),
            }
        })
        .collect()
}

/// Reports an invalid synchronization-machine transition.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum SyncError {
    /// An object arrived without being requested.
    UnexpectedObject(ObjectId),
    /// A fetch object acknowledgment was out of order.
    OutOfOrderObject {
        /// Object currently awaiting acknowledgment.
        expected: Box<ObjectId>,
        /// Object actually acknowledged.
        actual: Box<ObjectId>,
    },
    /// An object arrived after the atomic commit step began.
    ObjectAfterCommit(ObjectId),
    /// A repository result arrived outside the commit state.
    UnexpectedCommitResult,
}

impl fmt::Display for SyncError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnexpectedObject(id) => write!(
                formatter,
                "unexpected {} object {}",
                id.kind().as_str(),
                id.hex()
            ),
            Self::OutOfOrderObject { expected, actual } => write!(
                formatter,
                "out-of-order object: expected {}, got {}",
                expected.hex(),
                actual.hex()
            ),
            Self::ObjectAfterCommit(id) => {
                write!(formatter, "object {} arrived after commit began", id.hex())
            }
            Self::UnexpectedCommitResult => {
                formatter.write_str("push commit result was not expected")
            }
        }
    }
}

impl Error for SyncError {}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use super::{FetchAction, FetchMachine, PushAction, PushMachine, SelectedRef};
    use crate::{
        CommitId, FileId, ObjectId, RefKind, RefName, RefTarget, RepositoryState, StateId,
        Timestamp, TransactionRequest, TransactionResult,
    };

    #[test]
    fn fetch_retries_current_action_until_acknowledged() {
        let file = ObjectId::File(FileId::from_digest([1; 64]));
        let commit = ObjectId::Commit(CommitId::from_digest([2; 64]));
        let mut machine = FetchMachine::new(
            StateId::from_digest([3; 64]),
            vec![SelectedRef {
                kind: RefKind::Bookmark,
                name: RefName::new("main").expect("valid name"),
                target: RefTarget::normal(CommitId::from_digest([2; 64])),
            }],
            &BTreeSet::from([file, commit]),
            &BTreeSet::from([file]),
        );

        assert_eq!(machine.next_action(), FetchAction::SendObject(commit));
        assert_eq!(machine.next_action(), FetchAction::SendObject(commit));
        machine.object_sent(commit).expect("acknowledge");
        assert!(matches!(
            machine.next_action(),
            FetchAction::Complete { .. }
        ));
        assert_eq!(machine.next_action(), FetchAction::Done);
    }

    #[test]
    fn push_negotiates_missing_objects_before_commit() {
        let object = ObjectId::File(FileId::from_digest([1; 64]));
        let request = TransactionRequest {
            expected_state: StateId::from_digest([2; 64]),
            request_id: vec![3],
            actor_did: "did:plc:test".to_owned(),
            committed_at: Timestamp {
                millis_since_epoch: 4,
                tz_offset_minutes: 0,
            },
            updates: vec![],
        };
        let mut machine =
            PushMachine::new(request.clone(), &BTreeSet::from([object]), &BTreeSet::new());

        assert_eq!(machine.next_action(), PushAction::NeedObjects(vec![object]));
        assert_eq!(machine.next_action(), PushAction::Done);
        machine.object_received(object).expect("receive object");
        assert_eq!(machine.next_action(), PushAction::Commit(request));

        let state = RepositoryState {
            parent: None,
            bookmarks: BTreeMap::new(),
            tags: BTreeMap::new(),
            request_id: vec![3],
            request_digest: [5; 64],
            actor_did: "did:plc:test".to_owned(),
            committed_at: Timestamp {
                millis_since_epoch: 4,
                tz_offset_minutes: 0,
            },
            delta: vec![],
        };
        let result = TransactionResult {
            state_id: state.id(),
            state,
            replayed: false,
        };
        machine.committed(result.clone()).expect("commit result");
        assert_eq!(machine.next_action(), PushAction::Complete(result));
        assert_eq!(machine.next_action(), PushAction::Done);
    }
}
