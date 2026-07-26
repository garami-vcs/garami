use async_trait::async_trait;
use bytes::Bytes;
use garami::protocol::v1::{ObjectId, Ref, RefUpdate};
use thiserror::Error;

/// The protocol version implemented by this Ashi release.
pub const PROTOCOL_VERSION: ProtocolVersion = ProtocolVersion { major: 1, minor: 1 };

/// The object-format version implemented by this Ashi release.
pub const OBJECT_VERSION: ProtocolVersion = ProtocolVersion { major: 1, minor: 0 };

/// A negotiated protocol or object format version.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ProtocolVersion {
    /// The compatibility-breaking version.
    pub major: u32,
    /// The additive version.
    pub minor: u32,
}

/// Resource limits advertised to clients and enforced by the RPC adapter.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RepositoryLimits {
    /// Maximum size of one complete object.
    pub maximum_object_bytes: u64,
    /// Maximum body bytes accepted in one request stream.
    pub maximum_request_bytes: u64,
    /// Maximum concurrent streams advertised by the server.
    pub maximum_concurrent_streams: u32,
}

impl Default for RepositoryLimits {
    fn default() -> Self {
        Self {
            maximum_object_bytes: 4 * 1024 * 1024 * 1024,
            maximum_request_bytes: 8 * 1024 * 1024 * 1024,
            maximum_concurrent_streams: 32,
        }
    }
}

/// The current public state of one hosted repository.
#[derive(Clone, Debug, PartialEq)]
pub struct RepositoryAdvertisement {
    /// Stable repository DID.
    pub repository_id: String,
    /// Default published bookmark.
    pub default_bookmark: String,
    /// Current bookmarks and tags.
    pub refs: Vec<Ref>,
    /// Identifier of the current immutable repository-state snapshot.
    pub state_id: Bytes,
}

/// An immutable object with its verified typed identifier.
#[derive(Clone, Debug, PartialEq)]
pub struct StoredObject {
    /// Typed semantic object identifier.
    pub object_id: ObjectId,
    /// Raw object body.
    pub body: Bytes,
}

/// A reachability-scoped fetch prepared by repository storage.
#[derive(Clone, Debug, PartialEq)]
pub struct FetchPlan {
    /// Repository state captured for this fetch.
    pub state_id: Bytes,
    /// Published refs selected by the request.
    pub refs: Vec<Ref>,
    /// Verified object identifiers reachable from the selected refs.
    pub object_ids: Vec<ObjectId>,
}

/// A published ref selector which cannot carry a client-supplied reachability target.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RefSelector {
    /// Wire [`garami::protocol::v1::RefKind`] value.
    pub kind: i32,
    /// Bookmark or tag name.
    pub name: String,
}

/// One bounded object read made after a reachability-scoped fetch plan.
#[derive(Clone, Debug, PartialEq)]
pub struct ObjectSlice {
    /// Raw bytes beginning at the requested offset.
    pub data: Bytes,
    /// Whether this slice ends the object.
    pub end: bool,
}

/// A push proposal before its missing objects have been uploaded.
#[derive(Clone, Debug, PartialEq)]
pub struct PushProposal {
    /// Stable repository DID.
    pub repository_id: String,
    /// Client-generated idempotency key.
    pub request_id: Bytes,
    /// State observed when the client prepared the push.
    pub expected_state_id: Bytes,
    /// Atomic bookmark and tag updates.
    pub updates: Vec<RefUpdate>,
}

/// The server's first response to a push proposal.
#[derive(Clone, Debug, PartialEq)]
pub struct PushPreparation {
    /// Objects which must be uploaded before the transaction can commit.
    pub missing_objects: Vec<ObjectId>,
}

/// The final result of an atomic push transaction.
#[derive(Clone, Debug, PartialEq)]
pub struct PushResult {
    /// Current state after the transaction attempt.
    pub state_id: Bytes,
    /// Actual refs relevant to the attempted transaction.
    pub actual_refs: Vec<Ref>,
    /// Whether the proposed update committed.
    pub committed: bool,
}

/// Storage operations required by Ashi's public data plane.
///
/// Implementations must return only the object closure reachable from `selected_refs` in
/// [`RepositoryData::fetch`]. Uploaded objects remain unreachable until
/// [`RepositoryData::finish_push`] commits the corresponding ref transaction.
#[async_trait]
pub trait RepositoryData: Send + Sync + 'static {
    /// Reads the repository identity and current published state.
    async fn advertise(
        &self,
        repository_id: &str,
    ) -> Result<RepositoryAdvertisement, RepositoryError>;

    /// Captures the objects reachable from the selected published refs.
    async fn fetch(
        &self,
        repository_id: &str,
        expected_state_id: &[u8],
        selected_refs: &[RefSelector],
        known_roots: &[ObjectId],
    ) -> Result<FetchPlan, RepositoryError>;

    /// Reads one bounded slice from an object in a previously captured fetch plan.
    ///
    /// Implementations must reject objects that are not in `plan.object_ids`, even when another
    /// fetch at the same repository state selected a broader closure. This method is an internal
    /// continuation of [`RepositoryData::fetch`], not a public arbitrary-object read.
    async fn read_fetch_object(
        &self,
        repository_id: &str,
        plan: &FetchPlan,
        object_id: &ObjectId,
        offset: u64,
        maximum_bytes: usize,
    ) -> Result<ObjectSlice, RepositoryError>;

    /// Releases storage pins held for a completed, failed, or cancelled fetch.
    async fn finish_fetch(&self, repository_id: &str, plan: &FetchPlan);

    /// Checks leases and returns the object identifiers required by a push.
    async fn begin_push(
        &self,
        actor_did: &str,
        proposal: &PushProposal,
    ) -> Result<PushPreparation, RepositoryError>;

    /// Streams one bounded object chunk into an in-progress idempotent push.
    ///
    /// Storage must reject objects that were not returned by [`RepositoryData::begin_push`] for
    /// this request and verify the final typed semantic identifier before making an object
    /// available.
    async fn stage_object_chunk(
        &self,
        repository_id: &str,
        request_id: &[u8],
        object_id: &ObjectId,
        offset: u64,
        data: Bytes,
        end: bool,
    ) -> Result<(), RepositoryError>;

    /// Discovers direct dependencies after a staged object has been completely verified.
    ///
    /// The RPC adapter invokes this exactly once after the successful final chunk of each
    /// negotiated missing object. Storage must persist any newly allowed missing objects before
    /// returning them so a retry cannot upload an unnegotiated identifier.
    async fn finish_staged_object(
        &self,
        repository_id: &str,
        request_id: &[u8],
        object_id: &ObjectId,
    ) -> Result<PushPreparation, RepositoryError>;

    /// Releases storage pins and staged files for a failed or cancelled push.
    ///
    /// Calling this for an unknown or already-finished request is a successful no-op.
    async fn abort_push(
        &self,
        repository_id: &str,
        request_id: &[u8],
    ) -> Result<(), RepositoryError>;

    /// Atomically publishes the proposed refs after all objects are available.
    async fn finish_push(
        &self,
        actor_did: &str,
        proposal: PushProposal,
    ) -> Result<PushResult, RepositoryError>;
}

/// A repository storage or transaction failure.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum RepositoryError {
    /// The requested repository does not exist.
    #[error("repository {repository_id} was not found")]
    NotFound {
        /// Stable repository identity.
        repository_id: String,
    },
    /// A ref lease or expected repository state is stale.
    #[error("repository state changed; fetch before retrying the push")]
    StaleLease {
        /// Current state identifier.
        state_id: Bytes,
        /// Current ref targets relevant to the request.
        actual_refs: Vec<Ref>,
    },
    /// The request violates a repository invariant.
    #[error("invalid repository request: {message}")]
    Invalid {
        /// Actionable validation detail.
        message: String,
    },
    /// A negotiated resource limit was exceeded.
    #[error("repository limit exceeded: {message}")]
    Limit {
        /// Limit and observed value.
        message: String,
    },
    /// Repository storage could not complete the operation.
    #[error("repository storage failed: {message}")]
    Storage {
        /// Safe operator-facing detail.
        message: String,
    },
}
