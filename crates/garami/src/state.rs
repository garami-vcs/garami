//! Published repository references and atomic transaction values.

use std::collections::BTreeMap;
use std::error::Error;
use std::fmt;
use std::str::FromStr;

use blake2::digest::Update;

use crate::content_hash::{ContentHash, blake2b_hash};
use crate::object::{CommitId, ID_LENGTH, InvalidObjectId, Timestamp};

/// Identifies an immutable complete repository-state snapshot.
#[derive(Clone, Copy, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct StateId([u8; ID_LENGTH]);

impl StateId {
    /// Creates an identifier from its exact v1 digest.
    #[must_use]
    pub const fn from_digest(digest: [u8; ID_LENGTH]) -> Self {
        Self(digest)
    }

    /// Parses a state identifier from bytes.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidObjectId`] unless `bytes` contains exactly 64 bytes.
    pub fn from_bytes(bytes: impl AsRef<[u8]>) -> Result<Self, InvalidObjectId> {
        let bytes = bytes.as_ref();
        let digest = bytes
            .try_into()
            .map_err(|_| InvalidObjectId::InvalidLength {
                actual: bytes.len(),
            })?;
        Ok(Self(digest))
    }

    /// Returns the 64-byte semantic digest.
    #[must_use]
    pub const fn as_bytes(&self) -> &[u8; ID_LENGTH] {
        &self.0
    }

    /// Returns the lowercase hexadecimal representation.
    #[must_use]
    pub fn hex(&self) -> String {
        hex::encode(self.0)
    }
}

impl ContentHash for StateId {
    fn hash(&self, state: &mut impl Update) {
        self.0.as_slice().hash(state);
    }
}

impl fmt::Debug for StateId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_tuple("StateId").field(&self.hex()).finish()
    }
}

impl fmt::Display for StateId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.pad(&self.hex())
    }
}

impl FromStr for StateId {
    type Err = InvalidObjectId;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let bytes = hex::decode(value).map_err(|_| InvalidObjectId::InvalidHex)?;
        Self::from_bytes(bytes)
    }
}

/// A validated bookmark or tag name.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct RefName(String);

impl RefName {
    /// Creates a reference name.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidRefName`] for an empty name or one containing a control character.
    pub fn new(value: impl Into<String>) -> Result<Self, InvalidRefName> {
        let value = value.into();
        if value.is_empty() {
            return Err(InvalidRefName::Empty);
        }
        if let Some((offset, character)) = value
            .char_indices()
            .find(|(_, character)| character.is_control())
        {
            return Err(InvalidRefName::ControlCharacter { offset, character });
        }
        Ok(Self(value))
    }

    /// Returns the reference name.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl ContentHash for RefName {
    fn hash(&self, state: &mut impl Update) {
        self.0.hash(state);
    }
}

impl fmt::Display for RefName {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Reports an invalid shared reference name.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum InvalidRefName {
    /// The name was empty.
    Empty,
    /// The name contained a control character.
    ControlCharacter {
        /// UTF-8 byte offset.
        offset: usize,
        /// Rejected character.
        character: char,
    },
}

impl fmt::Display for InvalidRefName {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Empty => formatter.write_str("reference name must not be empty"),
            Self::ControlCharacter { offset, character } => write!(
                formatter,
                "reference name contains control character {character:?} at byte {offset}"
            ),
        }
    }
}

impl Error for InvalidRefName {}

/// The shared reference namespace.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum RefKind {
    /// A Jujutsu bookmark.
    Bookmark,
    /// A tag.
    Tag,
}

impl ContentHash for RefKind {
    fn hash(&self, state: &mut impl Update) {
        match self {
            Self::Bookmark => 0_u32.hash(state),
            Self::Tag => 1_u32.hash(state),
        }
    }
}

/// A resolved, absent, or conflicted shared reference target.
///
/// Terms alternate between adds and removes, beginning and ending with an add. Each term is
/// optional because Jujutsu ref conflicts can include absence, such as a delete-versus-move
/// conflict. V1 pushes accept only [`RefTarget::absent`] and [`RefTarget::normal`] as new targets.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct RefTarget {
    terms: Vec<Option<CommitId>>,
}

impl RefTarget {
    /// Creates an absent target.
    #[must_use]
    pub fn absent() -> Self {
        Self { terms: vec![None] }
    }

    /// Creates a resolved target pointing to `commit`.
    #[must_use]
    pub fn normal(commit: CommitId) -> Self {
        Self {
            terms: vec![Some(commit)],
        }
    }

    /// Creates a target from alternating optional terms.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidRefTarget`] unless `terms` has a nonzero odd length.
    pub fn from_terms(terms: Vec<Option<CommitId>>) -> Result<Self, InvalidRefTarget> {
        if terms.is_empty() || terms.len() % 2 == 0 {
            return Err(InvalidRefTarget {
                term_count: terms.len(),
            });
        }
        Ok(Self { terms })
    }

    /// Returns every alternating term, beginning and ending with an added term.
    #[must_use]
    pub fn terms(&self) -> &[Option<CommitId>] {
        &self.terms
    }

    /// Returns the removed optional terms.
    #[must_use]
    pub fn removes(&self) -> impl ExactSizeIterator<Item = &Option<CommitId>> {
        self.terms[1..].iter().step_by(2)
    }

    /// Returns the added optional terms.
    #[must_use]
    pub fn adds(&self) -> impl ExactSizeIterator<Item = &Option<CommitId>> {
        self.terms.iter().step_by(2)
    }

    /// Returns the resolved commit, or `None` for absent and conflicted targets.
    #[must_use]
    pub fn as_normal(&self) -> Option<&CommitId> {
        match self.terms.as_slice() {
            [Some(commit)] => Some(commit),
            _ => None,
        }
    }

    /// Returns whether the target is absent.
    #[must_use]
    pub fn is_absent(&self) -> bool {
        self.terms.as_slice() == [None]
    }

    /// Returns whether v1 accepts this value as a new push target.
    #[must_use]
    pub fn is_pushable(&self) -> bool {
        self.is_absent() || self.as_normal().is_some()
    }

    /// Returns every commit mentioned by the target.
    pub fn commit_ids(&self) -> impl Iterator<Item = &CommitId> {
        self.terms.iter().filter_map(Option::as_ref)
    }
}

impl Default for RefTarget {
    fn default() -> Self {
        Self::absent()
    }
}

impl ContentHash for RefTarget {
    fn hash(&self, state: &mut impl Update) {
        self.terms.hash(state);
    }
}

/// Reports an invalid alternating reference target.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct InvalidRefTarget {
    /// Number of supplied terms.
    pub term_count: usize,
}

impl fmt::Display for InvalidRefTarget {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "reference target must contain a nonzero odd number of terms, got {}",
            self.term_count
        )
    }
}

impl Error for InvalidRefTarget {}

/// One compare-and-swap update in a shared ref transaction.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct RefUpdate {
    /// Namespace to update.
    pub kind: RefKind,
    /// Reference name.
    pub name: RefName,
    /// Target the client expects.
    pub expected: RefTarget,
    /// Desired target.
    pub target: RefTarget,
}

impl ContentHash for RefUpdate {
    fn hash(&self, state: &mut impl Update) {
        self.kind.hash(state);
        self.name.hash(state);
        self.expected.hash(state);
        self.target.hash(state);
    }
}

/// A complete immutable shared-reference snapshot.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RepositoryState {
    /// Previous state in the single-node transaction chain.
    pub parent: Option<StateId>,
    /// Published bookmarks in name order.
    pub bookmarks: BTreeMap<RefName, RefTarget>,
    /// Published tags in name order.
    pub tags: BTreeMap<RefName, RefTarget>,
    /// Client-generated idempotency identifier.
    pub request_id: Vec<u8>,
    /// Semantic digest of the request payload.
    pub request_digest: [u8; ID_LENGTH],
    /// Authenticated actor DID.
    pub actor_did: String,
    /// Server-selected commit time.
    pub committed_at: Timestamp,
    /// Ref delta applied to the parent.
    pub delta: Vec<RefUpdate>,
}

impl RepositoryState {
    /// Computes this snapshot's semantic identifier.
    #[must_use]
    pub fn id(&self) -> StateId {
        StateId::from_digest(blake2b_hash(self))
    }

    /// Returns a reference target, treating a missing name as absent.
    #[must_use]
    pub fn target(&self, kind: RefKind, name: &RefName) -> RefTarget {
        let refs = match kind {
            RefKind::Bookmark => &self.bookmarks,
            RefKind::Tag => &self.tags,
        };
        refs.get(name).cloned().unwrap_or_default()
    }

    /// Applies a validated compare-and-swap request to this snapshot.
    ///
    /// This is a pure transition. Object reachability and idempotent-history lookup remain the
    /// repository implementation's responsibility.
    ///
    /// # Errors
    ///
    /// Returns [`TransactionError`] for a stale state or ref lease, duplicate update, empty
    /// request ID, or conflicted v1 push target.
    pub fn apply(&self, request: &TransactionRequest) -> Result<Self, TransactionError> {
        let actual_state = self.id();
        if request.expected_state != actual_state {
            return Err(TransactionError::StaleState {
                expected: Box::new(request.expected_state),
                actual: Box::new(actual_state),
            });
        }
        if request.request_id.is_empty() {
            return Err(TransactionError::EmptyRequestId);
        }

        let mut seen = std::collections::BTreeSet::new();
        for update in &request.updates {
            if !seen.insert((update.kind, update.name.clone())) {
                return Err(TransactionError::DuplicateUpdate {
                    kind: update.kind,
                    name: update.name.clone(),
                });
            }
            if !update.target.is_pushable() {
                return Err(TransactionError::ConflictedTarget {
                    kind: update.kind,
                    name: update.name.clone(),
                });
            }
            let actual = self.target(update.kind, &update.name);
            if actual != update.expected {
                return Err(TransactionError::StaleRef {
                    kind: update.kind,
                    name: update.name.clone(),
                    expected: Box::new(update.expected.clone()),
                    actual: Box::new(actual),
                });
            }
        }

        let mut next = self.clone();
        next.parent = Some(actual_state);
        next.request_id.clone_from(&request.request_id);
        next.request_digest = request.digest();
        next.actor_did.clone_from(&request.actor_did);
        next.committed_at = request.committed_at;
        next.delta.clone_from(&request.updates);
        for update in &request.updates {
            let refs = match update.kind {
                RefKind::Bookmark => &mut next.bookmarks,
                RefKind::Tag => &mut next.tags,
            };
            if update.target.is_absent() {
                refs.remove(&update.name);
            } else {
                refs.insert(update.name.clone(), update.target.clone());
            }
        }
        Ok(next)
    }
}

impl ContentHash for RepositoryState {
    fn hash(&self, state: &mut impl Update) {
        self.parent.hash(state);
        self.bookmarks.hash(state);
        self.tags.hash(state);
        self.request_id.hash(state);
        self.request_digest.as_slice().hash(state);
        self.actor_did.hash(state);
        self.committed_at.hash(state);
        self.delta.hash(state);
    }
}

/// An authenticated request to atomically change shared references.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TransactionRequest {
    /// State observed by the client.
    pub expected_state: StateId,
    /// Client-generated idempotency key.
    pub request_id: Vec<u8>,
    /// Authenticated actor DID.
    pub actor_did: String,
    /// Server-selected commit time.
    pub committed_at: Timestamp,
    /// Compare-and-swap ref updates.
    pub updates: Vec<RefUpdate>,
}

impl TransactionRequest {
    /// Computes the stable request payload digest used for idempotency checks.
    #[must_use]
    pub fn digest(&self) -> [u8; ID_LENGTH] {
        struct Payload<'a> {
            expected_state: &'a StateId,
            actor_did: &'a str,
            updates: &'a [RefUpdate],
        }

        impl ContentHash for Payload<'_> {
            fn hash(&self, state: &mut impl Update) {
                self.expected_state.hash(state);
                self.actor_did.hash(state);
                self.updates.hash(state);
            }
        }

        blake2b_hash(&Payload {
            expected_state: &self.expected_state,
            actor_did: &self.actor_did,
            updates: &self.updates,
        })
    }
}

/// The committed result of a shared-reference transaction.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TransactionResult {
    /// Published state identifier.
    pub state_id: StateId,
    /// Complete published snapshot.
    pub state: RepositoryState,
    /// Whether this result came from an idempotent retry.
    pub replayed: bool,
}

/// Reports why a shared-reference transaction could not be applied.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum TransactionError {
    /// The idempotency key was empty.
    EmptyRequestId,
    /// The expected repository state was stale.
    StaleState {
        /// Client-observed state.
        expected: Box<StateId>,
        /// Current server state.
        actual: Box<StateId>,
    },
    /// The same reference appeared twice in one transaction.
    DuplicateUpdate {
        /// Reference namespace.
        kind: RefKind,
        /// Duplicate name.
        name: RefName,
    },
    /// V1 does not accept a conflicted target as a push result.
    ConflictedTarget {
        /// Reference namespace.
        kind: RefKind,
        /// Rejected name.
        name: RefName,
    },
    /// A reference lease was stale.
    StaleRef {
        /// Reference namespace.
        kind: RefKind,
        /// Reference name.
        name: RefName,
        /// Client-observed target.
        expected: Box<RefTarget>,
        /// Current server target.
        actual: Box<RefTarget>,
    },
}

impl fmt::Display for TransactionError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyRequestId => formatter.write_str("transaction request ID must not be empty"),
            Self::StaleState { expected, actual } => {
                write!(
                    formatter,
                    "stale repository state: expected {expected}, current {actual}"
                )
            }
            Self::DuplicateUpdate { kind, name } => {
                write!(
                    formatter,
                    "transaction updates {kind:?} {name} more than once"
                )
            }
            Self::ConflictedTarget { kind, name } => {
                write!(
                    formatter,
                    "v1 cannot push conflicted target {kind:?} {name}"
                )
            }
            Self::StaleRef {
                kind,
                name,
                expected,
                actual,
            } => write!(
                formatter,
                "stale {kind:?} lease for {name}: expected {expected:?}, current {actual:?}"
            ),
        }
    }
}

impl Error for TransactionError {}

#[cfg(test)]
mod tests {
    use super::{RefKind, RefName, RefTarget, RefUpdate, RepositoryState, StateId};
    use crate::{CommitId, Timestamp};
    use std::collections::BTreeMap;

    #[test]
    fn absent_and_resolved_targets_are_pushable_but_conflicts_are_not() {
        let id = CommitId::from_digest([1; 64]);
        assert!(RefTarget::absent().is_pushable());
        assert!(RefTarget::normal(id).is_pushable());
        let conflicted =
            RefTarget::from_terms(vec![Some(id), Some(id), None]).expect("valid conflicted target");
        assert!(!conflicted.is_pushable());
        assert_eq!(conflicted.commit_ids().count(), 2);
    }

    #[test]
    fn state_hash_is_independent_of_map_insertion_order() {
        let names = [
            RefName::new("a").expect("valid name"),
            RefName::new("b").expect("valid name"),
        ];
        let commits = [
            CommitId::from_digest([1; 64]),
            CommitId::from_digest([2; 64]),
        ];
        let map1 = BTreeMap::from([
            (names[0].clone(), RefTarget::normal(commits[0])),
            (names[1].clone(), RefTarget::normal(commits[1])),
        ]);
        let map2 = BTreeMap::from([
            (names[1].clone(), RefTarget::normal(commits[1])),
            (names[0].clone(), RefTarget::normal(commits[0])),
        ]);
        let state = |bookmarks| RepositoryState {
            parent: Some(StateId::from_digest([3; 64])),
            bookmarks,
            tags: BTreeMap::new(),
            request_id: vec![4],
            request_digest: [5; 64],
            actor_did: "did:plc:actor".to_owned(),
            committed_at: Timestamp {
                millis_since_epoch: 6,
                tz_offset_minutes: 0,
            },
            delta: vec![RefUpdate {
                kind: RefKind::Bookmark,
                name: names[0].clone(),
                expected: RefTarget::absent(),
                target: RefTarget::normal(commits[0]),
            }],
        };

        assert_eq!(state(map1).id(), state(map2).id());
    }
}
