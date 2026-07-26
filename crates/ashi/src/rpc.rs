use std::collections::HashSet;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use futures_core::Stream;
use garami::protocol::v1::repository_server::Repository;
use garami::protocol::v1::{
    FetchComplete, FetchRequest, FetchResponse, FetchStart, NegotiateRequest, NegotiateResponse,
    ObjectChunk, ObjectId, ProtocolVersion as WireVersion, PushComplete, PushNeedObjects,
    PushRequest, PushResponse, RefKind, fetch_request, fetch_response, push_response,
};
use garami::protocol::{
    V1_MAX_KNOWN_ROOTS, V1_MAX_REF_SELECTORS, V1_MAX_SELECTIVE_OBJECT_REQUESTS,
};
use tokio::sync::{Semaphore, mpsc};
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status, Streaming};
use tracing::warn;

use crate::machine::validate_object_id;
use crate::{
    OBJECT_CHUNK_BYTES, OBJECT_VERSION, PROTOCOL_VERSION, ProtocolVersion, PushAction,
    PushAuthorizer, PushMachine, PushProposal, RefSelector, RepositoryData, RepositoryError,
    RepositoryLimits,
};

const SERVER_CAPABILITIES: &[&str] = &[
    "idempotent-push",
    "reachability-scoped-fetch",
    "resolved-ref-push",
    "selective-reachability-fetch",
];
const RESPONSE_BUFFER: usize = 4;
const STREAM_IDLE_TIMEOUT: Duration = Duration::from_secs(60);

type ResponseStream<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send + 'static>>;

/// Implements Garami's three public data-plane RPCs.
#[derive(Debug)]
pub struct AshiService<D, A> {
    data: Arc<D>,
    authorizer: Arc<A>,
    service_did: String,
    limits: RepositoryLimits,
    stream_permits: Arc<Semaphore>,
}

impl<D, A> AshiService<D, A> {
    /// Creates a service from repository storage and the Knot authorization bridge.
    #[must_use]
    pub fn new(
        data: Arc<D>,
        authorizer: Arc<A>,
        service_did: String,
        limits: RepositoryLimits,
    ) -> Self {
        let maximum_streams = usize::try_from(limits.maximum_concurrent_streams)
            .unwrap_or(Semaphore::MAX_PERMITS)
            .min(Semaphore::MAX_PERMITS);
        Self {
            data,
            authorizer,
            service_did,
            limits,
            stream_permits: Arc::new(Semaphore::new(maximum_streams)),
        }
    }
}

#[tonic::async_trait]
#[allow(clippy::too_many_lines)]
impl<D, A> Repository for AshiService<D, A>
where
    D: RepositoryData,
    A: PushAuthorizer,
{
    async fn negotiate(
        &self,
        request: Request<NegotiateRequest>,
    ) -> Result<Response<NegotiateResponse>, Status> {
        let _request_permit = Arc::clone(&self.stream_permits)
            .try_acquire_owned()
            .map_err(|_| Status::resource_exhausted("too many concurrent repository requests"))?;
        let request = request.into_inner();
        if request.repository_id.is_empty() {
            return Err(Status::invalid_argument("repository_id is required"));
        }
        let protocol_version = select_version(&request.protocol_versions, PROTOCOL_VERSION)
            .ok_or_else(|| Status::failed_precondition("no compatible protocol major version"))?;
        let object_version =
            select_version(&request.object_versions, OBJECT_VERSION).ok_or_else(|| {
                Status::failed_precondition("no compatible object-format major version")
            })?;
        let advertisement = self
            .data
            .advertise(&request.repository_id)
            .await
            .map_err(|error| repository_status(&error))?;
        let capabilities = SERVER_CAPABILITIES
            .iter()
            .filter(|capability| {
                request
                    .capabilities
                    .iter()
                    .any(|value| value == **capability)
            })
            .map(|value| (*value).to_owned())
            .collect();

        Ok(Response::new(NegotiateResponse {
            repository_id: advertisement.repository_id,
            default_bookmark: advertisement.default_bookmark,
            protocol_version: Some(wire_version(protocol_version)),
            object_version: Some(wire_version(object_version)),
            capabilities,
            maximum_object_bytes: self.limits.maximum_object_bytes,
            maximum_request_bytes: self.limits.maximum_request_bytes,
            maximum_concurrent_streams: self.limits.maximum_concurrent_streams,
            refs: advertisement.refs,
            state_id: advertisement.state_id.to_vec(),
            service_did: self.service_did.clone(),
        }))
    }

    type FetchStream = ResponseStream<FetchResponse>;

    async fn fetch(
        &self,
        request: Request<Streaming<FetchRequest>>,
    ) -> Result<Response<Self::FetchStream>, Status> {
        let stream_permit = Arc::clone(&self.stream_permits)
            .try_acquire_owned()
            .map_err(|_| Status::resource_exhausted("too many concurrent repository streams"))?;
        let mut inbound = request.into_inner();
        let first = tokio::time::timeout(STREAM_IDLE_TIMEOUT, inbound.message())
            .await
            .map_err(|_| Status::deadline_exceeded("fetch start timed out"))??
            .ok_or_else(|| Status::invalid_argument("fetch stream is empty"))?;
        let Some(fetch_request::Message::Start(start)) = first.message else {
            return Err(Status::invalid_argument("fetch must start with FetchStart"));
        };
        validate_fetch_start(&start)?;

        let selected_refs = start
            .refs
            .iter()
            .map(ref_selector)
            .collect::<Result<Vec<_>, _>>()?;
        let plan = self
            .data
            .fetch(
                &start.repository_id,
                &start.expected_state_id,
                &selected_refs,
                &start.known_roots,
            )
            .await
            .map_err(|error| repository_status(&error))?;
        let data = Arc::clone(&self.data);
        let repository_id = start.repository_id;
        let limits = self.limits;
        let (sender, receiver) = mpsc::channel(RESPONSE_BUFFER);

        tokio::spawn(async move {
            let _stream_permit = stream_permit;
            serve_fetch(
                data.as_ref(),
                &repository_id,
                &plan,
                limits,
                &mut inbound,
                &sender,
            )
            .await;
            data.finish_fetch(&repository_id, &plan).await;
        });

        Ok(Response::new(Box::pin(ReceiverStream::new(receiver))))
    }

    type PushStream = ResponseStream<PushResponse>;

    async fn push(
        &self,
        request: Request<Streaming<PushRequest>>,
    ) -> Result<Response<Self::PushStream>, Status> {
        let stream_permit = Arc::clone(&self.stream_permits)
            .try_acquire_owned()
            .map_err(|_| Status::resource_exhausted("too many concurrent repository streams"))?;
        let bearer_token = bearer_token(request.metadata())?;
        let mut inbound = request.into_inner();
        let data = Arc::clone(&self.data);
        let authorizer = Arc::clone(&self.authorizer);
        let limits = self.limits;
        let (sender, receiver) = mpsc::channel(RESPONSE_BUFFER);

        tokio::spawn(async move {
            let _stream_permit = stream_permit;
            let mut abort_key: Option<(String, bytes::Bytes)> = None;
            async {
                let mut machine =
                    PushMachine::new(limits.maximum_object_bytes, limits.maximum_request_bytes);
                let mut proposal: Option<PushProposal> = None;
                let mut actor_did: Option<String> = None;
                let mut missing_objects: Option<MissingObjects> = None;

                loop {
                    let request =
                        match tokio::time::timeout(STREAM_IDLE_TIMEOUT, inbound.message()).await {
                            Err(_) => {
                                let _ = sender
                                    .send(Err(Status::deadline_exceeded("push stream went idle")))
                                    .await;
                                return;
                            }
                            Ok(Ok(Some(request))) => request,
                            Ok(Ok(None)) => {
                                let _ = sender
                                    .send(Err(Status::invalid_argument(
                                        "push stream ended before PushFinish",
                                    )))
                                    .await;
                                return;
                            }
                            Ok(Err(status)) => {
                                let _ = sender.send(Err(status)).await;
                                return;
                            }
                        };
                    let action = match machine.accept(request) {
                        Ok(Some(action)) => action,
                        Ok(None) => continue,
                        Err(error) => {
                            let _ = sender
                                .send(Err(Status::invalid_argument(error.to_string())))
                                .await;
                            return;
                        }
                    };

                    match action {
                        PushAction::Begin(next_proposal) => {
                            let actor = match authorizer
                                .authorize(&bearer_token, &next_proposal.repository_id)
                                .await
                            {
                                Ok(actor) => actor,
                                Err(error) => {
                                    let _ = sender
                                        .send(Err(Status::permission_denied(error.to_string())))
                                        .await;
                                    return;
                                }
                            };
                            let preparation = match data.begin_push(&actor, &next_proposal).await {
                                Ok(preparation) => preparation,
                                Err(RepositoryError::StaleLease {
                                    state_id,
                                    actual_refs,
                                }) => {
                                    let _ = sender
                                        .send(Ok(push_complete(
                                            state_id.to_vec(),
                                            actual_refs,
                                            false,
                                        )))
                                        .await;
                                    return;
                                }
                                Err(error) => {
                                    let _ = sender.send(Err(repository_status(&error))).await;
                                    return;
                                }
                            };
                            abort_key = Some((
                                next_proposal.repository_id.clone(),
                                next_proposal.request_id.clone(),
                            ));
                            proposal = Some(next_proposal);
                            actor_did = Some(actor);
                            let normalized = match MissingObjects::new(preparation.missing_objects)
                            {
                                Ok(normalized) => normalized,
                                Err(error) => {
                                    let _ = sender.send(Err(missing_status(error))).await;
                                    return;
                                }
                            };
                            let response = PushResponse {
                                message: Some(push_response::Message::NeedObjects(
                                    PushNeedObjects {
                                        object_ids: normalized.all().to_vec(),
                                    },
                                )),
                            };
                            missing_objects = Some(normalized);
                            if sender.send(Ok(response)).await.is_err() {
                                return;
                            }
                        }
                        PushAction::StageChunk {
                            object_id,
                            offset,
                            data: chunk,
                            end,
                        } => {
                            let Some(current) = proposal.as_ref() else {
                                let _ = sender
                                    .send(Err(Status::internal("push lost proposal")))
                                    .await;
                                return;
                            };
                            let Some(missing) = missing_objects.as_mut() else {
                                let _ = sender
                                    .send(Err(Status::internal("push lost missing-object state")))
                                    .await;
                                return;
                            };
                            if !missing.contains(&object_id) {
                                let _ = sender
                                    .send(Err(Status::invalid_argument(
                                        "uploaded object was not negotiated as missing",
                                    )))
                                    .await;
                                return;
                            }
                            if let Err(error) = data
                                .stage_object_chunk(
                                    &current.repository_id,
                                    &current.request_id,
                                    &object_id,
                                    offset,
                                    chunk,
                                    end,
                                )
                                .await
                            {
                                let _ = sender.send(Err(repository_status(&error))).await;
                                return;
                            }
                            if end {
                                let preparation = match data
                                    .finish_staged_object(
                                        &current.repository_id,
                                        &current.request_id,
                                        &object_id,
                                    )
                                    .await
                                {
                                    Ok(preparation) => preparation,
                                    Err(error) => {
                                        let _ = sender.send(Err(repository_status(&error))).await;
                                        return;
                                    }
                                };
                                let newly_missing = match missing
                                    .complete(&object_id, preparation.missing_objects)
                                {
                                    Ok(newly_missing) => newly_missing,
                                    Err(error) => {
                                        let _ = sender.send(Err(missing_status(error))).await;
                                        return;
                                    }
                                };
                                let response = PushResponse {
                                    message: Some(push_response::Message::NeedObjects(
                                        PushNeedObjects {
                                            object_ids: newly_missing,
                                        },
                                    )),
                                };
                                if sender.send(Ok(response)).await.is_err() {
                                    return;
                                }
                            }
                        }
                        PushAction::Finish => {
                            let Some(missing) = missing_objects.as_ref() else {
                                let _ = sender
                                    .send(Err(Status::internal("push lost missing-object state")))
                                    .await;
                                return;
                            };
                            if !missing.is_empty() {
                                let _ = sender
                                    .send(Err(Status::failed_precondition(
                                        "push is missing negotiated objects",
                                    )))
                                    .await;
                                return;
                            }
                            let Some(current) = proposal.take() else {
                                let _ = sender
                                    .send(Err(Status::internal("push lost proposal")))
                                    .await;
                                return;
                            };
                            let Some(actor) = actor_did.take() else {
                                let _ = sender.send(Err(Status::internal("push lost actor"))).await;
                                return;
                            };
                            if let Err(error) =
                                authorizer.revalidate(&actor, &current.repository_id).await
                            {
                                let _ = sender
                                    .send(Err(Status::permission_denied(error.to_string())))
                                    .await;
                                return;
                            }
                            let result = match data.finish_push(&actor, current).await {
                                Ok(result) => result,
                                Err(RepositoryError::StaleLease {
                                    state_id,
                                    actual_refs,
                                }) => {
                                    let _ = sender
                                        .send(Ok(push_complete(
                                            state_id.to_vec(),
                                            actual_refs,
                                            false,
                                        )))
                                        .await;
                                    return;
                                }
                                Err(error) => {
                                    let _ = sender.send(Err(repository_status(&error))).await;
                                    return;
                                }
                            };
                            abort_key = None;
                            let _ = sender
                                .send(Ok(push_complete(
                                    result.state_id.to_vec(),
                                    result.actual_refs,
                                    result.committed,
                                )))
                                .await;
                            return;
                        }
                    }
                }
            }
            .await;
            if let Some((repository_id, request_id)) = abort_key {
                if let Err(error) = data.abort_push(&repository_id, &request_id).await {
                    warn!(
                        repository_id,
                        error = %error,
                        "failed to abort incomplete push session"
                    );
                }
            }
        });

        Ok(Response::new(Box::pin(ReceiverStream::new(receiver))))
    }
}

async fn serve_fetch<D: RepositoryData>(
    data: &D,
    repository_id: &str,
    plan: &crate::FetchPlan,
    limits: RepositoryLimits,
    inbound: &mut Streaming<FetchRequest>,
    sender: &mpsc::Sender<Result<FetchResponse, Status>>,
) {
    let continuation = match tokio::time::timeout(STREAM_IDLE_TIMEOUT, inbound.message()).await {
        Err(_) => {
            send_fetch_error(
                sender,
                Status::deadline_exceeded("fetch stream went idle before selecting a mode"),
            )
            .await;
            return;
        }
        Ok(Err(status)) => {
            send_fetch_error(sender, status).await;
            return;
        }
        Ok(Ok(continuation)) => continuation,
    };

    match fetch_mode(continuation) {
        FetchMode::Eager => stream_eager_fetch(data, repository_id, plan, limits, sender).await,
        FetchMode::Selective(request) => {
            stream_selective_fetch(data, repository_id, plan, limits, request, inbound, sender)
                .await;
        }
    }
}

#[derive(Debug)]
enum FetchMode {
    Eager,
    Selective(FetchRequest),
}

fn fetch_mode(continuation: Option<FetchRequest>) -> FetchMode {
    continuation.map_or(FetchMode::Eager, FetchMode::Selective)
}

async fn stream_eager_fetch<D: RepositoryData>(
    data: &D,
    repository_id: &str,
    plan: &crate::FetchPlan,
    limits: RepositoryLimits,
    sender: &mpsc::Sender<Result<FetchResponse, Status>>,
) {
    let mut response_bytes = 0_u64;
    for object_id in &plan.object_ids {
        let remaining = limits.maximum_request_bytes.saturating_sub(response_bytes);
        match stream_fetch_object(
            data,
            repository_id,
            plan,
            object_id,
            limits.maximum_object_bytes,
            remaining,
            sender,
        )
        .await
        {
            Ok(object_bytes) => response_bytes += object_bytes,
            Err(status) => {
                send_fetch_error(sender, status).await;
                return;
            }
        }
    }

    send_fetch_complete(plan, sender).await;
}

async fn stream_selective_fetch<D: RepositoryData>(
    data: &D,
    repository_id: &str,
    plan: &crate::FetchPlan,
    limits: RepositoryLimits,
    first: FetchRequest,
    inbound: &mut Streaming<FetchRequest>,
    sender: &mpsc::Sender<Result<FetchResponse, Status>>,
) {
    let mut selection = SelectiveFetch::new(plan);
    let mut response_bytes = 0_u64;
    let mut next = Some(first);

    loop {
        let Some(request) = next.take() else {
            send_fetch_complete(plan, sender).await;
            return;
        };
        let object_id = match selection.accept(request) {
            Ok(object_id) => object_id,
            Err(status) => {
                send_fetch_error(sender, status).await;
                return;
            }
        };
        let remaining = limits.maximum_request_bytes.saturating_sub(response_bytes);
        match stream_fetch_object(
            data,
            repository_id,
            plan,
            &object_id,
            limits.maximum_object_bytes,
            remaining,
            sender,
        )
        .await
        {
            Ok(object_bytes) => response_bytes += object_bytes,
            Err(status) => {
                send_fetch_error(sender, status).await;
                return;
            }
        }

        next = match tokio::time::timeout(STREAM_IDLE_TIMEOUT, inbound.message()).await {
            Err(_) => {
                send_fetch_error(
                    sender,
                    Status::deadline_exceeded("selective fetch stream went idle"),
                )
                .await;
                return;
            }
            Ok(Err(status)) => {
                send_fetch_error(sender, status).await;
                return;
            }
            Ok(Ok(request)) => request,
        };
    }
}

async fn stream_fetch_object<D: RepositoryData>(
    data: &D,
    repository_id: &str,
    plan: &crate::FetchPlan,
    object_id: &garami::protocol::v1::ObjectId,
    maximum_object_bytes: u64,
    remaining_request_bytes: u64,
    sender: &mpsc::Sender<Result<FetchResponse, Status>>,
) -> Result<u64, Status> {
    let mut offset = 0_u64;
    loop {
        let slice = data
            .read_fetch_object(repository_id, plan, object_id, offset, OBJECT_CHUNK_BYTES)
            .await
            .map_err(|error| repository_status(&error))?;
        if slice.data.len() > OBJECT_CHUNK_BYTES || (slice.data.is_empty() && !slice.end) {
            return Err(Status::internal(
                "repository returned an invalid object slice",
            ));
        }
        let length = slice.data.len() as u64;
        let object_length = offset
            .checked_add(length)
            .filter(|length| *length <= maximum_object_bytes)
            .ok_or_else(|| {
                Status::resource_exhausted("object exceeds the negotiated size limit")
            })?;
        if object_length > remaining_request_bytes {
            return Err(Status::resource_exhausted(
                "fetch exceeds the negotiated request size limit",
            ));
        }
        let response = FetchResponse {
            message: Some(fetch_response::Message::Object(ObjectChunk {
                object_id: Some(object_id.clone()),
                offset,
                data: slice.data.to_vec(),
                end: slice.end,
            })),
        };
        sender
            .send(Ok(response))
            .await
            .map_err(|_| Status::cancelled("fetch response stream was cancelled"))?;
        if slice.end {
            return Ok(object_length);
        }
        offset = object_length;
    }
}

async fn send_fetch_complete(
    plan: &crate::FetchPlan,
    sender: &mpsc::Sender<Result<FetchResponse, Status>>,
) {
    let complete = FetchResponse {
        message: Some(fetch_response::Message::Complete(FetchComplete {
            state_id: plan.state_id.to_vec(),
            refs: plan.refs.clone(),
        })),
    };
    let _ = sender.send(Ok(complete)).await;
}

async fn send_fetch_error(sender: &mpsc::Sender<Result<FetchResponse, Status>>, status: Status) {
    let _ = sender.send(Err(status)).await;
}

#[derive(Debug)]
struct SelectiveFetch {
    allowed: HashSet<(i32, Vec<u8>)>,
    requested: HashSet<(i32, Vec<u8>)>,
}

impl SelectiveFetch {
    fn new(plan: &crate::FetchPlan) -> Self {
        Self {
            allowed: plan.object_ids.iter().map(object_key).collect(),
            requested: HashSet::new(),
        }
    }

    fn accept(&mut self, request: FetchRequest) -> Result<garami::protocol::v1::ObjectId, Status> {
        let Some(fetch_request::Message::MissingObject(object_id)) = request.message else {
            return Err(Status::invalid_argument(
                "selective fetch accepts only missing_object continuations",
            ));
        };
        validate_object_id(&object_id)
            .map_err(|error| Status::invalid_argument(error.to_string()))?;
        let key = object_key(&object_id);
        if !self.allowed.contains(&key) {
            return Err(Status::invalid_argument(
                "requested object is outside the selected fetch closure",
            ));
        }
        if !self.requested.insert(key) {
            return Err(Status::invalid_argument(
                "selective fetch requested one object more than once",
            ));
        }
        if self.requested.len() > V1_MAX_SELECTIVE_OBJECT_REQUESTS {
            return Err(Status::resource_exhausted(
                "selective fetch contains too many object requests",
            ));
        }
        Ok(object_id)
    }
}

fn object_key(object_id: &garami::protocol::v1::ObjectId) -> (i32, Vec<u8>) {
    (object_id.kind, object_id.digest.clone())
}

fn select_version(offered: &[WireVersion], supported: ProtocolVersion) -> Option<ProtocolVersion> {
    offered
        .iter()
        .filter(|version| version.major == supported.major)
        .map(|version| ProtocolVersion {
            major: supported.major,
            minor: version.minor.min(supported.minor),
        })
        .max_by_key(|version| version.minor)
}

fn wire_version(version: ProtocolVersion) -> WireVersion {
    WireVersion {
        major: version.major,
        minor: version.minor,
    }
}

fn ref_selector(reference: &garami::protocol::v1::Ref) -> Result<RefSelector, Status> {
    let kind = RefKind::try_from(reference.kind)
        .map_err(|_| Status::invalid_argument("invalid ref kind"))?;
    if kind == RefKind::Unspecified || reference.name.is_empty() {
        return Err(Status::invalid_argument(
            "fetch ref selectors require kind and name",
        ));
    }
    Ok(RefSelector {
        kind: reference.kind,
        name: reference.name.clone(),
    })
}

fn bearer_token(metadata: &tonic::metadata::MetadataMap) -> Result<String, Status> {
    let value = metadata
        .get("authorization")
        .ok_or_else(|| Status::unauthenticated("push requires Authorization metadata"))?
        .to_str()
        .map_err(|_| Status::unauthenticated("Authorization metadata is not valid text"))?;
    value
        .strip_prefix("Bearer ")
        .filter(|token| !token.is_empty())
        .map(str::to_owned)
        .ok_or_else(|| Status::unauthenticated("push requires a bearer token"))
}

fn push_complete(
    state_id: Vec<u8>,
    actual_refs: Vec<garami::protocol::v1::Ref>,
    committed: bool,
) -> PushResponse {
    PushResponse {
        message: Some(push_response::Message::Complete(PushComplete {
            state_id,
            actual_refs,
            committed,
        })),
    }
}

#[derive(Debug)]
struct MissingObjects {
    pending: Vec<ObjectId>,
}

impl MissingObjects {
    fn new(candidates: Vec<ObjectId>) -> Result<Self, MissingObjectError> {
        let mut pending = Vec::new();
        extend_missing(&mut pending, candidates, None)?;
        Ok(Self { pending })
    }

    fn all(&self) -> &[ObjectId] {
        &self.pending
    }

    fn contains(&self, object_id: &ObjectId) -> bool {
        self.pending.contains(object_id)
    }

    fn is_empty(&self) -> bool {
        self.pending.is_empty()
    }

    fn complete(
        &mut self,
        completed: &ObjectId,
        discovered: Vec<ObjectId>,
    ) -> Result<Vec<ObjectId>, MissingObjectError> {
        let Some(index) = self
            .pending
            .iter()
            .position(|candidate| candidate == completed)
        else {
            return Err(MissingObjectError::NotNegotiated);
        };
        self.pending.swap_remove(index);

        let before = self.pending.len();
        extend_missing(&mut self.pending, discovered, Some(completed))?;
        Ok(self.pending[before..].to_vec())
    }
}

fn extend_missing(
    pending: &mut Vec<ObjectId>,
    candidates: Vec<ObjectId>,
    completed: Option<&ObjectId>,
) -> Result<(), MissingObjectError> {
    for candidate in candidates {
        validate_object_id(&candidate).map_err(|_| MissingObjectError::InvalidObjectId)?;
        if completed == Some(&candidate) {
            return Err(MissingObjectError::CompletedStillMissing);
        }
        if !pending.contains(&candidate) {
            pending.push(candidate);
        }
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum MissingObjectError {
    InvalidObjectId,
    CompletedStillMissing,
    NotNegotiated,
}

fn missing_status(error: MissingObjectError) -> Status {
    warn!(
        ?error,
        "repository returned invalid missing-object negotiation"
    );
    Status::internal("repository returned invalid missing-object negotiation")
}

fn validate_fetch_start(start: &FetchStart) -> Result<(), Status> {
    if start.repository_id.is_empty() {
        return Err(Status::invalid_argument("repository_id is required"));
    }
    if !start.expected_state_id.is_empty() && start.expected_state_id.len() != 64 {
        return Err(Status::invalid_argument("expected_state_id is invalid"));
    }
    if start.refs.len() > V1_MAX_REF_SELECTORS {
        return Err(Status::resource_exhausted(
            "fetch contains too many ref selectors",
        ));
    }
    if start.known_roots.len() > V1_MAX_KNOWN_ROOTS {
        return Err(Status::resource_exhausted(
            "fetch contains too many known roots",
        ));
    }
    Ok(())
}

fn repository_status(error: &RepositoryError) -> Status {
    match error {
        RepositoryError::NotFound { .. } => Status::not_found(error.to_string()),
        RepositoryError::StaleLease { .. } => Status::aborted(error.to_string()),
        RepositoryError::Invalid { .. } => Status::invalid_argument(error.to_string()),
        RepositoryError::Limit { .. } => Status::resource_exhausted(error.to_string()),
        RepositoryError::Storage { .. } => {
            warn!(error = %error, "repository operation failed");
            Status::internal("repository storage failed")
        }
    }
}

#[cfg(test)]
mod tests {
    use garami::protocol::v1::{FetchStart, ObjectKind, Ref as WireRef, fetch_request};

    use super::*;

    #[test]
    fn version_negotiation_rejects_incompatible_majors() {
        let offered = vec![WireVersion { major: 2, minor: 0 }];
        assert_eq!(select_version(&offered, PROTOCOL_VERSION), None);
    }

    #[test]
    fn version_negotiation_uses_the_supported_additive_minor() {
        let offered = vec![WireVersion { major: 1, minor: 9 }];
        assert_eq!(
            select_version(&offered, PROTOCOL_VERSION),
            Some(PROTOCOL_VERSION)
        );
        assert_eq!(
            select_version(&offered, OBJECT_VERSION),
            Some(OBJECT_VERSION)
        );
    }

    #[test]
    fn missing_objects_expand_from_commit_to_tree_file_and_copy_rounds() {
        let commit = object_id(ObjectKind::Commit, 1);
        let tree = object_id(ObjectKind::Tree, 2);
        let file = object_id(ObjectKind::File, 3);
        let copy = object_id(ObjectKind::Copy, 4);
        let mut missing = MissingObjects::new(vec![commit.clone()]).expect("initial commit");

        let first_round = missing
            .complete(&commit, vec![tree.clone(), copy.clone()])
            .expect("commit dependencies");
        assert_eq!(first_round, vec![tree.clone(), copy.clone()]);

        let second_round = missing
            .complete(&tree, vec![file.clone()])
            .expect("tree dependencies");
        assert_eq!(second_round, vec![file.clone()]);

        let copy_round = missing
            .complete(&copy, vec![file.clone()])
            .expect("copy dependency already pending");
        assert!(copy_round.is_empty());
        assert!(!missing.is_empty());

        let final_round = missing
            .complete(&file, Vec::new())
            .expect("file has no dependencies");
        assert!(final_round.is_empty());
        assert!(missing.is_empty());
    }

    #[test]
    fn completed_object_can_only_finish_one_negotiation_round() {
        let commit = object_id(ObjectKind::Commit, 1);
        let mut missing = MissingObjects::new(vec![commit.clone()]).expect("initial commit");
        missing
            .complete(&commit, Vec::new())
            .expect("first completion");

        let error = missing
            .complete(&commit, Vec::new())
            .expect_err("callback must not complete one object twice");
        assert_eq!(error, MissingObjectError::NotNegotiated);
    }

    #[test]
    fn fetch_start_caps_semantic_repeated_fields() {
        let mut start = FetchStart {
            repository_id: "did:plc:repo".to_owned(),
            expected_state_id: Vec::new(),
            refs: vec![WireRef::default(); V1_MAX_REF_SELECTORS + 1],
            known_roots: Vec::new(),
        };
        assert_eq!(
            validate_fetch_start(&start).unwrap_err().code(),
            tonic::Code::ResourceExhausted
        );

        start.refs.clear();
        start.known_roots = vec![ObjectId::default(); V1_MAX_KNOWN_ROOTS + 1];
        assert_eq!(
            validate_fetch_start(&start).unwrap_err().code(),
            tonic::Code::ResourceExhausted
        );
    }

    #[test]
    fn half_closed_legacy_fetch_selects_eager_mode() {
        assert!(matches!(fetch_mode(None), FetchMode::Eager));
    }

    #[test]
    fn selective_fetch_accepts_each_plan_object_once() {
        let allowed = object_id(ObjectKind::Commit, 1);
        let plan = fetch_plan(vec![allowed.clone()]);
        let mut selection = SelectiveFetch::new(&plan);

        assert_eq!(
            selection
                .accept(missing_object(allowed.clone()))
                .expect("selected object"),
            allowed
        );
        assert_eq!(
            selection
                .accept(missing_object(object_id(ObjectKind::Commit, 1)))
                .unwrap_err()
                .code(),
            tonic::Code::InvalidArgument
        );
    }

    #[test]
    fn selective_fetch_rejects_objects_outside_the_pinned_plan() {
        let plan = fetch_plan(vec![object_id(ObjectKind::Commit, 1)]);
        let mut selection = SelectiveFetch::new(&plan);

        assert_eq!(
            selection
                .accept(missing_object(object_id(ObjectKind::Tree, 2)))
                .unwrap_err()
                .code(),
            tonic::Code::InvalidArgument
        );
        assert_eq!(
            selection
                .accept(FetchRequest {
                    message: Some(fetch_request::Message::Start(FetchStart::default())),
                })
                .unwrap_err()
                .code(),
            tonic::Code::InvalidArgument
        );
    }

    #[test]
    fn selective_fetch_caps_total_object_requests() {
        let objects = (0..=V1_MAX_SELECTIVE_OBJECT_REQUESTS)
            .map(indexed_object_id)
            .collect::<Vec<_>>();
        let plan = fetch_plan(objects.clone());
        let mut selection = SelectiveFetch::new(&plan);

        for object_id in &objects[..V1_MAX_SELECTIVE_OBJECT_REQUESTS] {
            selection
                .accept(missing_object(object_id.clone()))
                .expect("request within cap");
        }
        assert_eq!(
            selection
                .accept(missing_object(
                    objects[V1_MAX_SELECTIVE_OBJECT_REQUESTS].clone()
                ))
                .unwrap_err()
                .code(),
            tonic::Code::ResourceExhausted
        );
    }

    fn fetch_plan(object_ids: Vec<ObjectId>) -> crate::FetchPlan {
        crate::FetchPlan {
            state_id: bytes::Bytes::from_static(&[0; 64]),
            refs: Vec::new(),
            object_ids,
        }
    }

    fn missing_object(object_id: ObjectId) -> FetchRequest {
        FetchRequest {
            message: Some(fetch_request::Message::MissingObject(object_id)),
        }
    }

    fn indexed_object_id(index: usize) -> ObjectId {
        let encoded = (index as u64).to_le_bytes();
        let mut digest = Vec::with_capacity(64);
        for _ in 0..8 {
            digest.extend_from_slice(&encoded);
        }
        ObjectId {
            kind: ObjectKind::Commit.into(),
            digest,
        }
    }

    fn object_id(kind: ObjectKind, byte: u8) -> ObjectId {
        ObjectId {
            kind: kind.into(),
            digest: vec![byte; 64],
        }
    }
}
