use bytes::Bytes;
use garami::protocol::convert::ref_target_from_wire;
use garami::protocol::v1::{
    FetchResponse, ObjectChunk, ObjectId, ObjectKind, PushRequest, RefTarget, fetch_response,
    push_request,
};
use garami::protocol::{V1_MAX_REF_UPDATES, V1_MAX_REQUEST_ID_BYTES};
use thiserror::Error;

use crate::{PushProposal, StoredObject};

/// The fixed maximum object-chunk payload sent or accepted by Ashi.
pub const OBJECT_CHUNK_BYTES: usize = 1024 * 1024;

/// Converts one in-memory object into bounded fetch protocol messages.
///
/// The Tonic adapter reads the same-sized slices directly from storage; this helper exists for
/// deterministic framing tests and small in-memory implementations.
#[must_use]
pub fn encode_fetch_object(object: StoredObject) -> Vec<FetchResponse> {
    let mut messages = Vec::new();
    encode_object(&mut messages, object);
    messages
}

fn encode_object(messages: &mut Vec<FetchResponse>, object: StoredObject) {
    if object.body.is_empty() {
        messages.push(object_response(object.object_id, 0, Vec::new(), true));
        return;
    }

    let mut offset = 0_u64;
    let chunk_count = object.body.len().div_ceil(OBJECT_CHUNK_BYTES);
    for (index, data) in object.body.chunks(OBJECT_CHUNK_BYTES).enumerate() {
        let end = index + 1 == chunk_count;
        messages.push(object_response(
            object.object_id.clone(),
            offset,
            data.to_vec(),
            end,
        ));
        offset += data.len() as u64;
    }
}

fn object_response(object_id: ObjectId, offset: u64, data: Vec<u8>, end: bool) -> FetchResponse {
    FetchResponse {
        message: Some(fetch_response::Message::Object(ObjectChunk {
            object_id: Some(object_id),
            offset,
            data,
            end,
        })),
    }
}

/// A side effect requested by the sans-I/O push stream machine.
#[derive(Clone, Debug, PartialEq)]
pub enum PushAction {
    /// Start an idempotent push transaction.
    Begin(PushProposal),
    /// Stream one bounded object chunk to repository staging.
    StageChunk {
        /// Typed semantic object identifier.
        object_id: ObjectId,
        /// Byte offset within the object.
        offset: u64,
        /// Chunk data, at most one MiB.
        data: Bytes,
        /// Whether this chunk ends the object.
        end: bool,
    },
    /// Attempt the final atomic ref transaction.
    Finish,
}

/// Validates ordering, object framing, and size limits for one push stream.
#[derive(Debug)]
pub struct PushMachine {
    phase: PushPhase,
    maximum_object_bytes: u64,
    maximum_request_bytes: u64,
    received_bytes: u64,
    current_object: Option<IncomingObject>,
}

impl PushMachine {
    /// Creates a machine which enforces the negotiated request limits.
    #[must_use]
    pub fn new(maximum_object_bytes: u64, maximum_request_bytes: u64) -> Self {
        Self {
            phase: PushPhase::WaitingForStart,
            maximum_object_bytes,
            maximum_request_bytes,
            received_bytes: 0,
            current_object: None,
        }
    }

    /// Accepts one decoded wire message without performing I/O.
    ///
    /// # Errors
    ///
    /// Returns [`StreamError`] for invalid ordering, malformed identifiers, conflicted targets,
    /// offsets, oversized chunks, or exceeded stream limits.
    pub fn accept(&mut self, request: PushRequest) -> Result<Option<PushAction>, StreamError> {
        let message = request.message.ok_or(StreamError::MissingMessage)?;
        match message {
            push_request::Message::Start(start) => {
                if self.phase != PushPhase::WaitingForStart {
                    return Err(StreamError::UnexpectedMessage("push start"));
                }
                if start.repository_id.is_empty() || start.request_id.is_empty() {
                    return Err(StreamError::InvalidStart);
                }
                if start.request_id.len() > V1_MAX_REQUEST_ID_BYTES {
                    return Err(StreamError::RequestIdTooLong);
                }
                if start.updates.len() > V1_MAX_REF_UPDATES {
                    return Err(StreamError::TooManyRefUpdates);
                }
                for update in &start.updates {
                    validate_expected_ref_target(update.expected.as_ref())?;
                    validate_new_ref_target(update.target.as_ref())?;
                }

                self.phase = PushPhase::Receiving;
                Ok(Some(PushAction::Begin(PushProposal {
                    repository_id: start.repository_id,
                    request_id: Bytes::from(start.request_id),
                    expected_state_id: Bytes::from(start.expected_state_id),
                    updates: start.updates,
                })))
            }
            push_request::Message::Object(chunk) => {
                if self.phase != PushPhase::Receiving {
                    return Err(StreamError::UnexpectedMessage("object chunk"));
                }
                self.accept_chunk(chunk)
            }
            push_request::Message::Finish(_) => {
                if self.phase != PushPhase::Receiving || self.current_object.is_some() {
                    return Err(StreamError::UnexpectedMessage("push finish"));
                }
                self.phase = PushPhase::Finished;
                Ok(Some(PushAction::Finish))
            }
        }
    }

    fn accept_chunk(&mut self, chunk: ObjectChunk) -> Result<Option<PushAction>, StreamError> {
        if chunk.data.len() > OBJECT_CHUNK_BYTES {
            return Err(StreamError::ChunkTooLarge {
                actual: chunk.data.len(),
            });
        }
        if chunk.data.is_empty() && !chunk.end {
            return Err(StreamError::EmptyNonFinalChunk);
        }
        self.received_bytes = self
            .received_bytes
            .checked_add(chunk.data.len() as u64)
            .ok_or(StreamError::RequestTooLarge)?;
        if self.received_bytes > self.maximum_request_bytes {
            return Err(StreamError::RequestTooLarge);
        }

        let object_id = chunk.object_id.ok_or(StreamError::MissingObjectId)?;
        validate_object_id(&object_id)?;
        let incoming = self
            .current_object
            .get_or_insert_with(|| IncomingObject::new(object_id.clone()));
        if incoming.object_id != object_id || chunk.offset != incoming.length {
            return Err(StreamError::InvalidObjectOffset {
                expected: incoming.length,
                actual: chunk.offset,
            });
        }
        let new_len = incoming.length + chunk.data.len() as u64;
        if new_len > self.maximum_object_bytes {
            return Err(StreamError::ObjectTooLarge);
        }
        incoming.length = new_len;
        let action = PushAction::StageChunk {
            object_id,
            offset: chunk.offset,
            data: Bytes::from(chunk.data),
            end: chunk.end,
        };
        if chunk.end {
            self.current_object = None;
        }
        Ok(Some(action))
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum PushPhase {
    WaitingForStart,
    Receiving,
    Finished,
}

#[derive(Debug)]
struct IncomingObject {
    object_id: ObjectId,
    length: u64,
}

impl IncomingObject {
    fn new(object_id: ObjectId) -> Self {
        Self {
            object_id,
            length: 0,
        }
    }
}

fn validate_expected_ref_target(target: Option<&RefTarget>) -> Result<(), StreamError> {
    let target = target.ok_or(StreamError::InvalidRefTarget)?;
    ref_target_from_wire(target).map_err(|_| StreamError::InvalidRefTarget)?;
    Ok(())
}

fn validate_new_ref_target(target: Option<&RefTarget>) -> Result<(), StreamError> {
    let target = target.ok_or(StreamError::InvalidRefTarget)?;
    let target = ref_target_from_wire(target).map_err(|_| StreamError::InvalidRefTarget)?;
    if !target.is_pushable() {
        return Err(StreamError::ConflictedRefTarget);
    }
    Ok(())
}

pub(crate) fn validate_object_id(object_id: &ObjectId) -> Result<(), StreamError> {
    let kind = ObjectKind::try_from(object_id.kind).map_err(|_| StreamError::InvalidObjectId)?;
    if kind == ObjectKind::Unspecified || object_id.digest.len() != 64 {
        return Err(StreamError::InvalidObjectId);
    }
    Ok(())
}

/// A deterministic push-stream protocol failure.
#[derive(Clone, Debug, Error, Eq, PartialEq)]
#[non_exhaustive]
pub enum StreamError {
    /// The protocol envelope did not contain a message.
    #[error("protocol envelope did not contain a message")]
    MissingMessage,
    /// A stream message was received in the wrong phase.
    #[error("unexpected {0}")]
    UnexpectedMessage(&'static str),
    /// The initial push message omitted its repository or request identity.
    #[error("push start requires repository_id and request_id")]
    InvalidStart,
    /// The idempotency key exceeded the v1 semantic limit.
    #[error("push request ID is too long")]
    RequestIdTooLong,
    /// The push contained more atomic ref updates than v1 permits.
    #[error("push contains too many ref updates")]
    TooManyRefUpdates,
    /// A ref update omitted a target or contained malformed alternating terms.
    #[error("reference target is missing or malformed")]
    InvalidRefTarget,
    /// A v1 push attempted to publish a conflicted ref target.
    #[error("v1 pushes accept only resolved or absent ref targets")]
    ConflictedRefTarget,
    /// An object chunk omitted its identifier.
    #[error("object chunk omitted object_id")]
    MissingObjectId,
    /// An object identifier has an unknown kind or a non-v1 digest length.
    #[error("object identifier is invalid")]
    InvalidObjectId,
    /// An object chunk was larger than one MiB.
    #[error("object chunk is {actual} bytes; the maximum is 1048576")]
    ChunkTooLarge {
        /// Received chunk size.
        actual: usize,
    },
    /// An empty chunk did not terminate its object.
    #[error("an empty object chunk must be final")]
    EmptyNonFinalChunk,
    /// An object chunk did not continue the current object at the expected offset.
    #[error("object chunk offset is {actual}; expected {expected}")]
    InvalidObjectOffset {
        /// Expected byte offset.
        expected: u64,
        /// Received byte offset.
        actual: u64,
    },
    /// One object exceeded the negotiated object-size limit.
    #[error("object exceeds the negotiated size limit")]
    ObjectTooLarge,
    /// The stream exceeded the negotiated request-size limit.
    #[error("push stream exceeds the negotiated request size limit")]
    RequestTooLarge,
}

#[cfg(test)]
mod tests {
    use garami::protocol::v1::{
        ObjectKind, PushFinish, PushStart, RefTerm, RefUpdate, push_request, ref_term,
    };

    use super::*;

    #[test]
    fn fetch_chunks_large_objects_without_empty_tail_chunks() {
        let body = Bytes::from(vec![7; OBJECT_CHUNK_BYTES + 1]);
        let messages = encode_fetch_object(StoredObject {
            object_id: object_id(),
            body,
        });

        let chunks: Vec<_> = messages
            .iter()
            .filter_map(|response| match response.message.as_ref() {
                Some(fetch_response::Message::Object(chunk)) => Some(chunk),
                _ => None,
            })
            .collect();
        assert_eq!(chunks.len(), 2);
        assert_eq!(chunks[0].data.len(), OBJECT_CHUNK_BYTES);
        assert!(!chunks[0].end);
        assert_eq!(chunks[1].data.len(), 1);
        assert!(chunks[1].end);
    }

    #[test]
    fn push_rejects_a_chunk_larger_than_one_mib() {
        let mut machine = PushMachine::new(u64::MAX, u64::MAX);
        machine.accept(start()).expect("start is valid");
        let error = machine
            .accept(PushRequest {
                message: Some(push_request::Message::Object(ObjectChunk {
                    object_id: Some(object_id()),
                    offset: 0,
                    data: vec![0; OBJECT_CHUNK_BYTES + 1],
                    end: true,
                })),
            })
            .expect_err("oversized chunk must fail");

        assert_eq!(
            error,
            StreamError::ChunkTooLarge {
                actual: OBJECT_CHUNK_BYTES + 1
            }
        );
    }

    #[test]
    fn push_requires_contiguous_object_offsets() {
        let mut machine = PushMachine::new(u64::MAX, u64::MAX);
        machine.accept(start()).expect("start is valid");
        let error = machine
            .accept(PushRequest {
                message: Some(push_request::Message::Object(ObjectChunk {
                    object_id: Some(object_id()),
                    offset: 3,
                    data: b"object".to_vec(),
                    end: true,
                })),
            })
            .expect_err("a gap must fail");

        assert_eq!(
            error,
            StreamError::InvalidObjectOffset {
                expected: 0,
                actual: 3
            }
        );
    }

    #[test]
    fn push_rejects_empty_non_final_chunks() {
        let mut machine = PushMachine::new(u64::MAX, u64::MAX);
        machine.accept(start()).expect("start is valid");
        let error = machine
            .accept(PushRequest {
                message: Some(push_request::Message::Object(ObjectChunk {
                    object_id: Some(object_id()),
                    offset: 0,
                    data: Vec::new(),
                    end: false,
                })),
            })
            .expect_err("empty non-final chunks must not consume unlimited CPU");

        assert_eq!(error, StreamError::EmptyNonFinalChunk);
    }

    #[test]
    fn push_cannot_finish_a_partial_object() {
        let mut machine = PushMachine::new(u64::MAX, u64::MAX);
        machine.accept(start()).expect("start is valid");
        machine
            .accept(PushRequest {
                message: Some(push_request::Message::Object(ObjectChunk {
                    object_id: Some(object_id()),
                    offset: 0,
                    data: b"partial".to_vec(),
                    end: false,
                })),
            })
            .expect("partial chunk is valid");

        let error = machine
            .accept(PushRequest {
                message: Some(push_request::Message::Finish(PushFinish {})),
            })
            .expect_err("partial object cannot be committed");
        assert_eq!(error, StreamError::UnexpectedMessage("push finish"));
    }

    #[test]
    fn push_accepts_a_conflicted_expected_lease_target() {
        let mut request = start();
        let Some(push_request::Message::Start(start)) = request.message.as_mut() else {
            panic!("test request must start a push");
        };
        start.updates.push(RefUpdate {
            kind: 1,
            name: "main".to_owned(),
            expected: Some(ref_target(vec![
                commit_term(1),
                absent_term(),
                commit_term(3),
            ])),
            target: Some(ref_target(vec![commit_term(4)])),
        });

        let mut machine = PushMachine::new(u64::MAX, u64::MAX);
        machine
            .accept(request)
            .expect("conflicted expected target is a valid lease");
    }

    #[test]
    fn push_rejects_a_conflicted_new_target() {
        let mut request = start();
        let Some(push_request::Message::Start(start)) = request.message.as_mut() else {
            panic!("test request must start a push");
        };
        start.updates.push(RefUpdate {
            kind: 1,
            name: "main".to_owned(),
            expected: Some(ref_target(vec![absent_term()])),
            target: Some(ref_target(vec![
                commit_term(1),
                absent_term(),
                commit_term(3),
            ])),
        });

        let mut machine = PushMachine::new(u64::MAX, u64::MAX);
        let error = machine
            .accept(request)
            .expect_err("conflicted publication must fail");
        assert_eq!(error, StreamError::ConflictedRefTarget);
    }

    #[test]
    fn push_rejects_malformed_ref_terms() {
        let mut request = start();
        let Some(push_request::Message::Start(start)) = request.message.as_mut() else {
            panic!("test request must start a push");
        };
        start.updates.push(RefUpdate {
            kind: 1,
            name: "main".to_owned(),
            expected: Some(ref_target(vec![absent_term()])),
            target: Some(ref_target(Vec::new())),
        });

        let mut machine = PushMachine::new(u64::MAX, u64::MAX);
        let error = machine
            .accept(request)
            .expect_err("an empty term sequence must fail");
        assert_eq!(error, StreamError::InvalidRefTarget);
    }

    #[test]
    fn push_caps_request_identity_and_ref_update_counts() {
        let mut request = start();
        let Some(push_request::Message::Start(push_start)) = request.message.as_mut() else {
            panic!("test request must start a push");
        };
        push_start.request_id = vec![1; V1_MAX_REQUEST_ID_BYTES + 1];

        let mut machine = PushMachine::new(u64::MAX, u64::MAX);
        assert_eq!(
            machine.accept(request).unwrap_err(),
            StreamError::RequestIdTooLong
        );

        let mut request = start();
        let Some(push_request::Message::Start(push_start)) = request.message.as_mut() else {
            panic!("test request must start a push");
        };
        push_start.updates = vec![RefUpdate::default(); V1_MAX_REF_UPDATES + 1];

        let mut machine = PushMachine::new(u64::MAX, u64::MAX);
        assert_eq!(
            machine.accept(request).unwrap_err(),
            StreamError::TooManyRefUpdates
        );
    }

    fn start() -> PushRequest {
        PushRequest {
            message: Some(push_request::Message::Start(PushStart {
                repository_id: "did:plc:repo".to_owned(),
                request_id: vec![1; 16],
                expected_state_id: Vec::new(),
                updates: Vec::new(),
            })),
        }
    }

    fn object_id() -> ObjectId {
        ObjectId {
            kind: ObjectKind::File.into(),
            digest: vec![2; 64],
        }
    }

    fn ref_target(terms: Vec<RefTerm>) -> RefTarget {
        RefTarget { terms }
    }

    fn commit_term(byte: u8) -> RefTerm {
        RefTerm {
            value: Some(ref_term::Value::CommitId(vec![byte; 64])),
        }
    }

    fn absent_term() -> RefTerm {
        RefTerm {
            value: Some(ref_term::Value::Absent(true)),
        }
    }
}
