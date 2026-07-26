//! Streaming HTTPS transport for Ashi repositories.

use std::collections::{HashSet, VecDeque};
use std::error::Error;
use std::future::Future;
use std::io::Cursor;
use std::time::Duration;

use garami::protocol::convert::{object_id_from_wire, reference_from_wire};
use garami::protocol::v1;
use garami::protocol::{
    V1_GRPC_MESSAGE_BYTES, V1_MAX_KNOWN_ROOTS, V1_MAX_REF_SELECTORS, V1_MAX_REF_UPDATES,
    V1_MAX_REQUEST_ID_BYTES,
};
use garami::{ObjectId, RepositoryId};
use thiserror::Error;
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::metadata::{Ascii, MetadataValue};
use tonic::transport::{Certificate, Channel, ClientTlsConfig, Endpoint};
use tonic::{Request, Streaming};

use crate::RemoteEndpoint;

/// The fixed object payload size used by protocol version 1.
pub const OBJECT_CHUNK_BYTES: usize = 1024 * 1024;
const SEMANTIC_ID_BYTES: usize = 64;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(15);
const RPC_TIMEOUT: Duration = Duration::from_secs(30 * 60);

type BoxError = Box<dyn Error + Send + Sync + 'static>;

/// Negotiated bounds applied to one fetch or push.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TransferLimits {
    /// Maximum encoded size of one object.
    pub maximum_object_bytes: u64,
    /// Maximum cumulative encoded object bytes in one request.
    pub maximum_request_bytes: u64,
}

impl TransferLimits {
    /// Extracts transfer limits from a successful negotiation.
    #[must_use]
    pub const fn from_negotiation(response: &v1::NegotiateResponse) -> Self {
        Self {
            maximum_object_bytes: response.maximum_object_bytes,
            maximum_request_bytes: response.maximum_request_bytes,
        }
    }
}

/// One framing-validated fetch chunk.
///
/// The transport guarantees a valid typed ID, contiguous offsets, bounded chunks, and exactly one
/// final chunk per object. The sink must verify the object's semantic ID before publishing it;
/// [`garami::FileRepository::install_stream`] provides that verification for the standard local
/// backend.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FetchChunk {
    /// Typed semantic object identifier.
    pub object_id: ObjectId,
    /// Byte offset within this object.
    pub offset: u64,
    /// At most one MiB of encoded object data.
    pub data: Vec<u8>,
    /// Whether this is the object's final chunk.
    pub end: bool,
}

/// An HTTPS client for Ashi's native repository service.
#[derive(Clone, Debug)]
pub struct AshiClient {
    inner: v1::repository_client::RepositoryClient<Channel>,
}

impl AshiClient {
    /// Connects to an Ashi endpoint.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the TLS channel cannot be established.
    pub async fn connect(endpoint: &RemoteEndpoint) -> Result<Self, TransportError> {
        Self::connect_with_tls(endpoint, None).await
    }

    /// Connects to Ashi while adding a PEM-encoded CA to the platform trust store.
    ///
    /// The additional CA augments native platform roots; it never disables certificate, hostname,
    /// or HTTPS verification. This is intended for deterministic private deployments and local
    /// acceptance environments whose CA is not installed system-wide.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the certificate is malformed, TLS cannot be configured, or
    /// the channel cannot be established.
    pub async fn connect_with_extra_ca(
        endpoint: &RemoteEndpoint,
        extra_ca_pem: &[u8],
    ) -> Result<Self, TransportError> {
        Self::connect_with_tls(endpoint, Some(extra_ca_pem)).await
    }

    async fn connect_with_tls(
        endpoint: &RemoteEndpoint,
        extra_ca_pem: Option<&[u8]>,
    ) -> Result<Self, TransportError> {
        let mut tls = ClientTlsConfig::new().with_native_roots();
        if let Some(pem) = extra_ca_pem {
            let certificates = rustls_pemfile::certs(&mut Cursor::new(pem))
                .collect::<Result<Vec<_>, _>>()
                .map_err(|source| TransportError::InvalidExtraCa {
                    message: source.to_string(),
                })?;
            if certificates.is_empty() {
                return Err(TransportError::InvalidExtraCa {
                    message: "PEM does not contain an X.509 certificate".to_owned(),
                });
            }
            tls = tls.ca_certificate(Certificate::from_pem(pem));
        }
        let channel = Endpoint::from_shared(endpoint.as_str().to_owned())
            .map_err(TransportError::Endpoint)?
            .tls_config(tls)
            .map_err(TransportError::TlsConfig)?
            .connect_timeout(CONNECT_TIMEOUT)
            .timeout(RPC_TIMEOUT)
            .connect()
            .await
            .map_err(TransportError::Connect)?;
        Ok(Self {
            inner: v1::repository_client::RepositoryClient::new(channel)
                .max_decoding_message_size(V1_GRPC_MESSAGE_BYTES)
                .max_encoding_message_size(V1_GRPC_MESSAGE_BYTES),
        })
    }

    /// Negotiates protocol and object format version 1 with the server.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the RPC fails or the server selects an incompatible major
    /// version.
    pub async fn negotiate(
        &mut self,
        repository: &RepositoryId,
    ) -> Result<v1::NegotiateResponse, TransportError> {
        let request = negotiation_request(repository);
        let response = self
            .inner
            .negotiate(request)
            .await
            .map_err(TransportError::Rpc)?
            .into_inner();
        validate_version("protocol", response.protocol_version.as_ref())?;
        validate_version("object", response.object_version.as_ref())?;
        validate_negotiation(&response, repository)?;
        Ok(response)
    }

    /// Fetches a selected reachable closure into a caller-provided streaming sink.
    ///
    /// `sink` is called once per validated chunk and may write directly to a bounded temporary
    /// file. It should publish an object only after its final semantic ID has been verified.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] for RPC, framing, limit, reference, or sink failures.
    pub async fn fetch<F, Fut, E>(
        &mut self,
        start: v1::FetchStart,
        limits: TransferLimits,
        mut sink: F,
    ) -> Result<v1::FetchComplete, TransportError>
    where
        F: FnMut(FetchChunk) -> Fut,
        Fut: Future<Output = Result<(), E>>,
        E: Error + Send + Sync + 'static,
    {
        validate_fetch_start(&start)?;
        let request = v1::FetchRequest {
            message: Some(v1::fetch_request::Message::Start(start)),
        };
        let response = self
            .inner
            .fetch(tokio_stream::iter([request]))
            .await
            .map_err(TransportError::Rpc)?;
        let mut inbound = response.into_inner();
        let mut machine = FetchMachine::new(limits);

        while let Some(response) = inbound.message().await.map_err(TransportError::Rpc)? {
            match machine.accept(response)? {
                FetchAction::Chunk(chunk) => {
                    sink(chunk)
                        .await
                        .map_err(|error| TransportError::Sink(Box::new(error)))?;
                }
                FetchAction::Complete(complete) => return Ok(complete),
            }
        }

        Err(TransportError::Protocol(
            "fetch stream ended before FetchComplete",
        ))
    }

    /// Atomically pushes reference updates and every object requested by Ashi.
    ///
    /// Ashi acknowledges every completed object with `PushNeedObjects`, including an empty list.
    /// This makes dependency discovery deterministic across repeated rounds. `open_object` is
    /// called only for IDs the server requested, and each reader is consumed in one-MiB chunks.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] for authentication metadata, RPC, framing, limit, or object
    /// source failures.
    pub async fn push<F, Fut, R, E>(
        &mut self,
        start: v1::PushStart,
        bearer_token: &str,
        limits: TransferLimits,
        mut open_object: F,
    ) -> Result<v1::PushComplete, TransportError>
    where
        F: FnMut(ObjectId) -> Fut,
        Fut: Future<Output = Result<R, E>>,
        R: AsyncRead + Unpin,
        E: Error + Send + Sync + 'static,
    {
        validate_push_start(&start)?;
        let authorization = bearer_metadata(bearer_token)?;
        let (sender, receiver) = mpsc::channel(2);
        sender
            .send(push_start(start))
            .await
            .map_err(|_| TransportError::RequestStreamClosed)?;

        let mut request = Request::new(ReceiverStream::new(receiver));
        request
            .metadata_mut()
            .insert("authorization", authorization);
        let response = self
            .inner
            .push(request)
            .await
            .map_err(TransportError::Rpc)?;
        let mut inbound = response.into_inner();
        let mut rounds = PushRounds::default();
        let mut sent_bytes = 0_u64;

        let first = next_push_response(&mut inbound).await?;
        if let Some(complete) = rounds.accept(first)? {
            return Ok(complete);
        }

        while let Some(object_id) = rounds.next_object() {
            let mut reader = open_object(object_id)
                .await
                .map_err(|error| TransportError::ObjectSource(Box::new(error)))?;
            let remaining = limits
                .maximum_request_bytes
                .checked_sub(sent_bytes)
                .ok_or(TransportError::RequestTooLarge)?;
            let object_bytes = send_object(
                &sender,
                object_id,
                &mut reader,
                limits.maximum_object_bytes,
                remaining,
            )
            .await?;
            sent_bytes += object_bytes;

            let acknowledgement = next_push_response(&mut inbound).await?;
            if let Some(complete) = rounds.accept(acknowledgement)? {
                return Err(TransportError::UnexpectedPushComplete {
                    committed: complete.committed,
                });
            }
        }

        sender
            .send(v1::PushRequest {
                message: Some(v1::push_request::Message::Finish(v1::PushFinish {})),
            })
            .await
            .map_err(|_| TransportError::RequestStreamClosed)?;
        let response = next_push_response(&mut inbound).await?;
        rounds
            .accept(response)?
            .ok_or(TransportError::Protocol("push did not finish atomically"))
    }
}

fn negotiation_request(repository: &RepositoryId) -> v1::NegotiateRequest {
    let version = v1::ProtocolVersion { major: 1, minor: 0 };
    v1::NegotiateRequest {
        repository_id: repository.as_str().to_owned(),
        protocol_versions: vec![version],
        object_versions: vec![version],
        capabilities: vec![
            "idempotent-push".to_owned(),
            "reachability-scoped-fetch".to_owned(),
            "resolved-ref-push".to_owned(),
        ],
    }
}

async fn send_object<R>(
    sender: &mpsc::Sender<v1::PushRequest>,
    object_id: ObjectId,
    reader: &mut R,
    maximum_object_bytes: u64,
    remaining_request_bytes: u64,
) -> Result<u64, TransportError>
where
    R: AsyncRead + Unpin,
{
    let wire_id = garami::protocol::convert::object_id_to_wire(object_id);
    let mut buffer = vec![0_u8; OBJECT_CHUNK_BYTES];
    let mut offset = 0_u64;

    loop {
        let read = reader
            .read(&mut buffer)
            .await
            .map_err(TransportError::ReadObject)?;
        let end = read < buffer.len();
        let next_offset = offset
            .checked_add(read as u64)
            .ok_or(TransportError::ObjectTooLarge)?;
        if next_offset > maximum_object_bytes {
            return Err(TransportError::ObjectTooLarge);
        }
        if next_offset > remaining_request_bytes {
            return Err(TransportError::RequestTooLarge);
        }
        let chunk = v1::ObjectChunk {
            object_id: Some(wire_id.clone()),
            offset,
            data: buffer[..read].to_vec(),
            end,
        };
        sender
            .send(v1::PushRequest {
                message: Some(v1::push_request::Message::Object(chunk)),
            })
            .await
            .map_err(|_| TransportError::RequestStreamClosed)?;
        offset = next_offset;
        if end {
            return Ok(offset);
        }
    }
}

fn push_start(start: v1::PushStart) -> v1::PushRequest {
    v1::PushRequest {
        message: Some(v1::push_request::Message::Start(start)),
    }
}

async fn next_push_response(
    inbound: &mut Streaming<v1::PushResponse>,
) -> Result<v1::PushResponse, TransportError> {
    inbound
        .message()
        .await
        .map_err(TransportError::Rpc)?
        .ok_or(TransportError::Protocol(
            "push stream ended before PushComplete",
        ))
}

fn validate_push_start(start: &v1::PushStart) -> Result<(), TransportError> {
    if start.repository_id.is_empty() || start.request_id.is_empty() {
        return Err(TransportError::Protocol(
            "push requires repository and request IDs",
        ));
    }
    if start.request_id.len() > V1_MAX_REQUEST_ID_BYTES {
        return Err(TransportError::Protocol("push request ID is too long"));
    }
    if start.updates.len() > V1_MAX_REF_UPDATES {
        return Err(TransportError::Protocol(
            "push contains too many ref updates",
        ));
    }
    for update in &start.updates {
        let update = garami::protocol::convert::ref_update_from_wire(update)
            .map_err(TransportError::InvalidWire)?;
        if !update.target.is_pushable() {
            return Err(TransportError::Protocol(
                "v1 push target must be resolved or absent",
            ));
        }
    }
    Ok(())
}

fn validate_fetch_start(start: &v1::FetchStart) -> Result<(), TransportError> {
    if start.repository_id.is_empty() {
        return Err(TransportError::Protocol("fetch requires a repository ID"));
    }
    if !start.expected_state_id.is_empty() && start.expected_state_id.len() != SEMANTIC_ID_BYTES {
        return Err(TransportError::Protocol(
            "fetch expected state ID is invalid",
        ));
    }
    if start.refs.len() > V1_MAX_REF_SELECTORS {
        return Err(TransportError::Protocol(
            "fetch contains too many ref selectors",
        ));
    }
    if start.known_roots.len() > V1_MAX_KNOWN_ROOTS {
        return Err(TransportError::Protocol(
            "fetch contains too many known roots",
        ));
    }
    for selector in &start.refs {
        let kind = v1::RefKind::try_from(selector.kind);
        if matches!(kind, Ok(v1::RefKind::Unspecified) | Err(_)) || selector.name.is_empty() {
            return Err(TransportError::Protocol("fetch ref selector is invalid"));
        }
    }
    for root in &start.known_roots {
        object_id_from_wire(root).map_err(TransportError::InvalidWire)?;
    }
    Ok(())
}

fn validate_version(
    kind: &'static str,
    version: Option<&v1::ProtocolVersion>,
) -> Result<(), TransportError> {
    let Some(version) = version else {
        return Err(TransportError::MissingVersion { kind });
    };
    if version.major != 1 {
        return Err(TransportError::IncompatibleVersion {
            kind,
            major: version.major,
        });
    }
    Ok(())
}

fn validate_negotiation(
    response: &v1::NegotiateResponse,
    requested_repository: &RepositoryId,
) -> Result<(), TransportError> {
    if response.repository_id != requested_repository.as_str() {
        return Err(TransportError::RepositoryIdentityMismatch {
            requested: requested_repository.as_str().to_owned(),
            actual: response.repository_id.clone(),
        });
    }
    if response.state_id.len() != SEMANTIC_ID_BYTES
        || response.maximum_object_bytes == 0
        || response.maximum_request_bytes == 0
    {
        return Err(TransportError::Protocol(
            "Ashi returned an incomplete negotiation",
        ));
    }
    if !is_did(&response.service_did) {
        return Err(TransportError::InvalidServiceDid(
            response.service_did.clone(),
        ));
    }
    for reference in &response.refs {
        reference_from_wire(reference).map_err(TransportError::InvalidWire)?;
    }
    Ok(())
}

fn is_did(value: &str) -> bool {
    let Some((scheme, method_specific)) = value.split_once(':') else {
        return false;
    };
    if scheme != "did" {
        return false;
    }
    let Some((method, identifier)) = method_specific.split_once(':') else {
        return false;
    };
    !method.is_empty()
        && !identifier.is_empty()
        && method
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit())
        && !identifier
            .bytes()
            .any(|byte| byte.is_ascii_whitespace() || matches!(byte, b'/' | b'?' | b'#'))
}

fn bearer_metadata(token: &str) -> Result<MetadataValue<Ascii>, TransportError> {
    if token.is_empty() {
        return Err(TransportError::InvalidBearerToken);
    }
    format!("Bearer {token}")
        .parse()
        .map_err(|_| TransportError::InvalidBearerToken)
}

#[derive(Debug)]
enum FetchAction {
    Chunk(FetchChunk),
    Complete(v1::FetchComplete),
}

#[derive(Debug)]
struct FetchMachine {
    limits: TransferLimits,
    current: Option<(ObjectId, u64)>,
    completed: HashSet<ObjectId>,
    received_bytes: u64,
    finished: bool,
}

impl FetchMachine {
    fn new(limits: TransferLimits) -> Self {
        Self {
            limits,
            current: None,
            completed: HashSet::new(),
            received_bytes: 0,
            finished: false,
        }
    }

    fn accept(&mut self, response: v1::FetchResponse) -> Result<FetchAction, TransportError> {
        if self.finished {
            return Err(TransportError::Protocol(
                "fetch sent data after FetchComplete",
            ));
        }
        match response.message {
            Some(v1::fetch_response::Message::Object(chunk)) => self.accept_chunk(chunk),
            Some(v1::fetch_response::Message::Complete(complete)) => {
                if self.current.is_some() {
                    return Err(TransportError::Protocol("fetch completed during an object"));
                }
                if complete.state_id.len() != SEMANTIC_ID_BYTES {
                    return Err(TransportError::Protocol(
                        "FetchComplete contains an invalid state ID",
                    ));
                }
                for reference in &complete.refs {
                    reference_from_wire(reference).map_err(TransportError::InvalidWire)?;
                }
                self.finished = true;
                Ok(FetchAction::Complete(complete))
            }
            None => Err(TransportError::Protocol(
                "fetch response omitted its message",
            )),
        }
    }

    fn accept_chunk(&mut self, chunk: v1::ObjectChunk) -> Result<FetchAction, TransportError> {
        if chunk.data.len() > OBJECT_CHUNK_BYTES {
            return Err(TransportError::ChunkTooLarge {
                actual: chunk.data.len(),
            });
        }
        if chunk.data.is_empty() && !chunk.end {
            return Err(TransportError::Protocol(
                "empty fetch chunk did not end its object",
            ));
        }
        let wire_id = chunk
            .object_id
            .as_ref()
            .ok_or(TransportError::Protocol("fetch chunk omitted object ID"))?;
        let object_id = object_id_from_wire(wire_id).map_err(TransportError::InvalidWire)?;
        if self.completed.contains(&object_id) {
            return Err(TransportError::Protocol(
                "fetch repeated a completed object",
            ));
        }

        let expected = match self.current {
            Some((current, offset)) if current == object_id => offset,
            Some(_) => {
                return Err(TransportError::Protocol(
                    "fetch interleaved two object bodies",
                ));
            }
            None => 0,
        };
        if chunk.offset != expected {
            return Err(TransportError::InvalidObjectOffset {
                expected,
                actual: chunk.offset,
            });
        }

        let object_length = expected
            .checked_add(chunk.data.len() as u64)
            .ok_or(TransportError::ObjectTooLarge)?;
        self.received_bytes = self
            .received_bytes
            .checked_add(chunk.data.len() as u64)
            .ok_or(TransportError::RequestTooLarge)?;
        if object_length > self.limits.maximum_object_bytes {
            return Err(TransportError::ObjectTooLarge);
        }
        if self.received_bytes > self.limits.maximum_request_bytes {
            return Err(TransportError::RequestTooLarge);
        }

        if chunk.end {
            self.completed.insert(object_id);
            self.current = None;
        } else {
            self.current = Some((object_id, object_length));
        }
        Ok(FetchAction::Chunk(FetchChunk {
            object_id,
            offset: chunk.offset,
            data: chunk.data,
            end: chunk.end,
        }))
    }
}

#[derive(Debug, Default)]
struct PushRounds {
    pending: VecDeque<ObjectId>,
    requested: HashSet<ObjectId>,
    awaiting_acknowledgement: bool,
}

impl PushRounds {
    fn accept(
        &mut self,
        response: v1::PushResponse,
    ) -> Result<Option<v1::PushComplete>, TransportError> {
        match response.message {
            Some(v1::push_response::Message::NeedObjects(needed)) => {
                self.awaiting_acknowledgement = false;
                for wire_id in needed.object_ids {
                    let object_id =
                        object_id_from_wire(&wire_id).map_err(TransportError::InvalidWire)?;
                    if !self.requested.insert(object_id) {
                        return Err(TransportError::Protocol(
                            "Ashi requested the same object more than once",
                        ));
                    }
                    self.pending.push_back(object_id);
                }
                Ok(None)
            }
            Some(v1::push_response::Message::Complete(complete)) => {
                if complete.state_id.len() != SEMANTIC_ID_BYTES {
                    return Err(TransportError::Protocol(
                        "PushComplete contains an invalid state ID",
                    ));
                }
                for reference in &complete.actual_refs {
                    reference_from_wire(reference).map_err(TransportError::InvalidWire)?;
                }
                Ok(Some(complete))
            }
            None => Err(TransportError::Protocol(
                "push response omitted its message",
            )),
        }
    }

    fn next_object(&mut self) -> Option<ObjectId> {
        if self.awaiting_acknowledgement {
            return None;
        }
        let object_id = self.pending.pop_front()?;
        self.awaiting_acknowledgement = true;
        Some(object_id)
    }
}

/// Reports a failure while communicating with Ashi.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum TransportError {
    /// The endpoint could not be converted into a Tonic endpoint.
    #[error("invalid Ashi endpoint: {0}")]
    Endpoint(tonic::transport::Error),
    /// The HTTPS verifier or additional CA could not be configured.
    #[error("invalid Ashi TLS configuration: {0}")]
    TlsConfig(tonic::transport::Error),
    /// The configured additional trust file did not contain a valid PEM certificate.
    #[error("invalid additional Ashi CA: {message}")]
    InvalidExtraCa {
        /// Certificate parsing failure.
        message: String,
    },
    /// The TLS connection could not be established.
    #[error("failed to connect to Ashi: {0}")]
    Connect(tonic::transport::Error),
    /// The gRPC request failed.
    #[error("Ashi request failed: {0}")]
    Rpc(tonic::Status),
    /// The server omitted a selected version.
    #[error("Ashi did not select a {kind} version")]
    MissingVersion {
        /// The independently versioned format.
        kind: &'static str,
    },
    /// The server selected an unsupported major version.
    #[error("Ashi selected unsupported {kind} major version {major}")]
    IncompatibleVersion {
        /// The independently versioned format.
        kind: &'static str,
        /// The unsupported major version.
        major: u32,
    },
    /// A decoded protocol value failed Garami validation.
    #[error("Ashi returned invalid wire data: {0}")]
    InvalidWire(#[source] garami::protocol::convert::WireError),
    /// Ashi answered for a different hosted repository.
    #[error("Ashi answered for repository {actual:?}; requested {requested:?}")]
    RepositoryIdentityMismatch {
        /// Repository DID sent in the request.
        requested: String,
        /// Repository identity returned by Ashi.
        actual: String,
    },
    /// Ashi returned a value that cannot be an AT Protocol service audience.
    #[error("Ashi returned invalid Knot service DID {0:?}")]
    InvalidServiceDid(String),
    /// The server violated an ordering or completeness rule.
    #[error("Ashi protocol error: {0}")]
    Protocol(&'static str),
    /// A fetch chunk exceeded the v1 one-MiB bound.
    #[error("Ashi sent an object chunk of {actual} bytes; the maximum is 1048576")]
    ChunkTooLarge {
        /// Received chunk size.
        actual: usize,
    },
    /// An object chunk did not continue at the expected offset.
    #[error("object chunk offset is {actual}; expected {expected}")]
    InvalidObjectOffset {
        /// Expected byte offset.
        expected: u64,
        /// Received byte offset.
        actual: u64,
    },
    /// One object exceeded its negotiated bound.
    #[error("object exceeds the negotiated size limit")]
    ObjectTooLarge,
    /// Cumulative object bytes exceeded the negotiated request bound.
    #[error("transfer exceeds the negotiated request size limit")]
    RequestTooLarge,
    /// The local fetch sink failed.
    #[error("local fetch sink failed: {0}")]
    Sink(#[source] BoxError),
    /// The local object source failed.
    #[error("local push object source failed: {0}")]
    ObjectSource(#[source] BoxError),
    /// Reading a local object failed.
    #[error("failed to read local push object: {0}")]
    ReadObject(#[source] std::io::Error),
    /// The push bearer token was empty or invalid as gRPC metadata.
    #[error("push bearer token is invalid")]
    InvalidBearerToken,
    /// The request stream closed before the client finished sending.
    #[error("Ashi closed the request stream early")]
    RequestStreamClosed,
    /// Ashi completed a push while object negotiation was still active.
    #[error("Ashi completed a push before PushFinish (committed: {committed})")]
    UnexpectedPushComplete {
        /// Whether Ashi claimed to commit the premature response.
        committed: bool,
    },
}

#[cfg(test)]
mod tests {
    use garami::FileId;
    use garami::protocol::convert::object_id_to_wire;
    use garami::protocol::v1::{ObjectChunk, PushNeedObjects, fetch_response, push_response};

    use super::*;

    fn object_id(byte: u8) -> ObjectId {
        ObjectId::File(FileId::from_digest([byte; SEMANTIC_ID_BYTES]))
    }

    fn chunk(id: ObjectId, offset: u64, data: &[u8], end: bool) -> v1::FetchResponse {
        v1::FetchResponse {
            message: Some(fetch_response::Message::Object(ObjectChunk {
                object_id: Some(object_id_to_wire(id)),
                offset,
                data: data.to_vec(),
                end,
            })),
        }
    }

    #[test]
    fn fetch_machine_accepts_contiguous_bounded_objects() {
        let limits = TransferLimits {
            maximum_object_bytes: 8,
            maximum_request_bytes: 16,
        };
        let mut machine = FetchMachine::new(limits);
        let id = object_id(1);

        let FetchAction::Chunk(first) = machine.accept(chunk(id, 0, b"abc", false)).unwrap() else {
            panic!("expected a chunk");
        };
        assert_eq!(first.offset, 0);
        let FetchAction::Chunk(last) = machine.accept(chunk(id, 3, b"d", true)).unwrap() else {
            panic!("expected a chunk");
        };
        assert!(last.end);
    }

    #[test]
    fn fetch_machine_rejects_interleaved_objects() {
        let mut machine = FetchMachine::new(TransferLimits {
            maximum_object_bytes: 8,
            maximum_request_bytes: 16,
        });
        machine.accept(chunk(object_id(1), 0, b"a", false)).unwrap();

        let error = machine
            .accept(chunk(object_id(2), 0, b"b", true))
            .unwrap_err();
        assert!(matches!(error, TransportError::Protocol(_)));
    }

    #[test]
    fn push_rounds_require_an_acknowledgement_per_object() {
        let first = object_id(1);
        let discovered = object_id(2);
        let mut rounds = PushRounds::default();
        rounds
            .accept(v1::PushResponse {
                message: Some(push_response::Message::NeedObjects(PushNeedObjects {
                    object_ids: vec![object_id_to_wire(first)],
                })),
            })
            .unwrap();

        assert_eq!(rounds.next_object(), Some(first));
        assert_eq!(rounds.next_object(), None);
        rounds
            .accept(v1::PushResponse {
                message: Some(push_response::Message::NeedObjects(PushNeedObjects {
                    object_ids: vec![object_id_to_wire(discovered)],
                })),
            })
            .unwrap();
        assert_eq!(rounds.next_object(), Some(discovered));
    }

    #[test]
    fn push_rounds_reject_duplicate_requests() {
        let id = object_id(1);
        let response = || v1::PushResponse {
            message: Some(push_response::Message::NeedObjects(PushNeedObjects {
                object_ids: vec![object_id_to_wire(id)],
            })),
        };
        let mut rounds = PushRounds::default();
        rounds.accept(response()).unwrap();

        let error = rounds.accept(response()).unwrap_err();
        assert!(matches!(error, TransportError::Protocol(_)));
    }

    #[test]
    fn invalid_bearer_values_fail_before_the_rpc() {
        assert!(matches!(
            bearer_metadata("bad\nvalue"),
            Err(TransportError::InvalidBearerToken)
        ));
    }

    #[test]
    fn client_caps_request_identity_and_repeated_fields_before_rpc() {
        let mut push = v1::PushStart {
            repository_id: "did:plc:repo".to_owned(),
            request_id: vec![1; V1_MAX_REQUEST_ID_BYTES + 1],
            expected_state_id: Vec::new(),
            updates: Vec::new(),
        };
        assert!(matches!(
            validate_push_start(&push),
            Err(TransportError::Protocol("push request ID is too long"))
        ));

        push.request_id = vec![1; 16];
        push.updates = vec![v1::RefUpdate::default(); V1_MAX_REF_UPDATES + 1];
        assert!(matches!(
            validate_push_start(&push),
            Err(TransportError::Protocol(
                "push contains too many ref updates"
            ))
        ));

        let mut fetch = v1::FetchStart {
            repository_id: "did:plc:repo".to_owned(),
            expected_state_id: Vec::new(),
            refs: vec![v1::Ref::default(); V1_MAX_REF_SELECTORS + 1],
            known_roots: Vec::new(),
        };
        assert!(matches!(
            validate_fetch_start(&fetch),
            Err(TransportError::Protocol(
                "fetch contains too many ref selectors"
            ))
        ));

        fetch.refs.clear();
        fetch.known_roots = vec![v1::ObjectId::default(); V1_MAX_KNOWN_ROOTS + 1];
        assert!(matches!(
            validate_fetch_start(&fetch),
            Err(TransportError::Protocol(
                "fetch contains too many known roots"
            ))
        ));
    }

    #[test]
    fn negotiation_is_bound_to_repository_and_knot_did() {
        let requested = RepositoryId::new("did:plc:repository").unwrap();
        let response = |repository_id: &str, service_did: &str| v1::NegotiateResponse {
            repository_id: repository_id.to_owned(),
            default_bookmark: "main".to_owned(),
            protocol_version: None,
            object_version: None,
            capabilities: Vec::new(),
            maximum_object_bytes: 1,
            maximum_request_bytes: 1,
            maximum_concurrent_streams: 1,
            refs: Vec::new(),
            state_id: vec![0; SEMANTIC_ID_BYTES],
            service_did: service_did.to_owned(),
        };

        assert!(
            validate_negotiation(
                &response(requested.as_str(), "did:web:knot.example"),
                &requested
            )
            .is_ok()
        );
        assert!(matches!(
            validate_negotiation(
                &response("did:plc:other", "did:web:knot.example"),
                &requested
            ),
            Err(TransportError::RepositoryIdentityMismatch { .. })
        ));
        assert!(matches!(
            validate_negotiation(
                &response(requested.as_str(), "did:web:knot.example#tangled_ashi"),
                &requested
            ),
            Err(TransportError::InvalidServiceDid(_))
        ));
    }

    #[test]
    fn existing_ukemi_client_retains_protocol_1_0_eager_fetch() {
        let repository = RepositoryId::new("did:plc:repository").unwrap();
        let request = negotiation_request(&repository);

        assert_eq!(
            request.protocol_versions,
            [v1::ProtocolVersion { major: 1, minor: 0 }]
        );
        assert!(
            !request
                .capabilities
                .iter()
                .any(|capability| capability == "selective-reachability-fetch")
        );
    }

    #[tokio::test]
    async fn push_chunks_object_bodies_at_one_mibibyte() {
        let id = object_id(1);
        let body = vec![7_u8; OBJECT_CHUNK_BYTES + 1];
        let mut reader = std::io::Cursor::new(body);
        let (sender, mut receiver) = mpsc::channel(2);

        let sent = send_object(&sender, id, &mut reader, u64::MAX, u64::MAX)
            .await
            .unwrap();
        drop(sender);

        let first = receiver.recv().await.unwrap();
        let second = receiver.recv().await.unwrap();
        let Some(v1::push_request::Message::Object(first)) = first.message else {
            panic!("expected an object chunk");
        };
        let Some(v1::push_request::Message::Object(second)) = second.message else {
            panic!("expected an object chunk");
        };
        assert_eq!(sent, (OBJECT_CHUNK_BYTES + 1) as u64);
        assert_eq!(first.data.len(), OBJECT_CHUNK_BYTES);
        assert!(!first.end);
        assert_eq!(second.offset, OBJECT_CHUNK_BYTES as u64);
        assert_eq!(second.data, vec![7]);
        assert!(second.end);
    }

    #[tokio::test]
    async fn extra_ca_must_contain_a_pem_certificate() {
        let endpoint = RemoteEndpoint::new("https://knot.example").unwrap();
        let error = AshiClient::connect_with_extra_ca(&endpoint, b"not a certificate")
            .await
            .unwrap_err();

        assert!(matches!(error, TransportError::InvalidExtraCa { .. }));
    }
}
