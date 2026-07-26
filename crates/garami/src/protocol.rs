//! Generated native repository protocol types.

/// Maximum encoded size of one v1 gRPC message.
///
/// Object bodies use one-MiB chunks and may be much larger in aggregate. This bound applies to
/// each Protobuf envelope, including ref advertisements and push proposals.
pub const V1_GRPC_MESSAGE_BYTES: usize = 4 * 1024 * 1024;

/// Maximum length of a client-generated v1 idempotency key.
pub const V1_MAX_REQUEST_ID_BYTES: usize = 256;

/// Maximum number of bookmark or tag selectors in one v1 fetch.
pub const V1_MAX_REF_SELECTORS: usize = 4_096;

/// Maximum number of bookmark or tag updates in one v1 push.
pub const V1_MAX_REF_UPDATES: usize = 4_096;

/// Maximum number of client-known object roots in one v1 fetch.
pub const V1_MAX_KNOWN_ROOTS: usize = 4_096;

/// Maximum number of plan-scoped object continuations in one selective v1 fetch.
pub const V1_MAX_SELECTIVE_OBJECT_REQUESTS: usize = 4_096;

/// Maximum number of alternating terms in one v1 reference target.
pub const V1_MAX_REF_TARGET_TERMS: usize = 4_096;

/// Version 1 of the Garami repository protocol.
#[allow(missing_docs, clippy::all, clippy::pedantic)]
pub mod v1 {
    tonic::include_proto!("garami.v1");
}

/// Validated conversions between the durable domain model and v1 wire messages.
pub mod convert {
    use thiserror::Error;

    use super::v1 as wire;
    use crate::object::InvalidObjectId;
    use crate::{
        InvalidRefName, InvalidRefTarget, ObjectId, ObjectKind, RefKind, RefName, RefTarget,
        RefUpdate,
    };

    /// Converts a domain object identifier to its v1 wire envelope.
    #[must_use]
    pub fn object_id_to_wire(id: ObjectId) -> wire::ObjectId {
        wire::ObjectId {
            kind: match id.kind() {
                ObjectKind::File => wire::ObjectKind::File as i32,
                ObjectKind::Symlink => wire::ObjectKind::Symlink as i32,
                ObjectKind::Tree => wire::ObjectKind::Tree as i32,
                ObjectKind::Commit => wire::ObjectKind::Commit as i32,
                ObjectKind::Copy => wire::ObjectKind::Copy as i32,
            },
            digest: id.as_bytes().to_vec(),
        }
    }

    /// Parses and validates a v1 object identifier.
    ///
    /// # Errors
    ///
    /// Returns [`WireError`] for an unknown kind or a digest of the wrong length.
    pub fn object_id_from_wire(id: &wire::ObjectId) -> Result<ObjectId, WireError> {
        let kind = match wire::ObjectKind::try_from(id.kind) {
            Ok(wire::ObjectKind::File) => ObjectKind::File,
            Ok(wire::ObjectKind::Symlink) => ObjectKind::Symlink,
            Ok(wire::ObjectKind::Tree) => ObjectKind::Tree,
            Ok(wire::ObjectKind::Commit) => ObjectKind::Commit,
            Ok(wire::ObjectKind::Copy) => ObjectKind::Copy,
            Ok(wire::ObjectKind::Unspecified) | Err(_) => {
                return Err(WireError::InvalidEnum {
                    field: "object_id.kind",
                    value: id.kind,
                });
            }
        };
        ObjectId::from_bytes(kind, &id.digest).map_err(WireError::InvalidObjectId)
    }

    /// Converts a lossless domain ref target to alternating optional wire terms.
    #[must_use]
    pub fn ref_target_to_wire(target: &RefTarget) -> wire::RefTarget {
        wire::RefTarget {
            terms: target
                .terms()
                .iter()
                .map(|term| wire::RefTerm {
                    value: Some(match term {
                        Some(id) => wire::ref_term::Value::CommitId(id.as_bytes().to_vec()),
                        None => wire::ref_term::Value::Absent(true),
                    }),
                })
                .collect(),
        }
    }

    /// Parses a lossless alternating v1 ref target.
    ///
    /// # Errors
    ///
    /// Returns [`WireError`] for a missing term value, false absence marker, invalid commit ID, or
    /// invalid alternating term count.
    pub fn ref_target_from_wire(target: &wire::RefTarget) -> Result<RefTarget, WireError> {
        if target.terms.len() > super::V1_MAX_REF_TARGET_TERMS {
            return Err(WireError::LimitExceeded {
                field: "ref_target.terms",
                actual: target.terms.len(),
                maximum: super::V1_MAX_REF_TARGET_TERMS,
            });
        }
        let terms = target
            .terms
            .iter()
            .map(|term| match term.value.as_ref() {
                Some(wire::ref_term::Value::CommitId(id)) => crate::CommitId::from_bytes(id)
                    .map(Some)
                    .map_err(WireError::InvalidObjectId),
                Some(wire::ref_term::Value::Absent(true)) => Ok(None),
                Some(wire::ref_term::Value::Absent(false)) | None => {
                    Err(WireError::MissingField("ref_target.terms.value"))
                }
            })
            .collect::<Result<Vec<_>, _>>()?;
        RefTarget::from_terms(terms).map_err(WireError::InvalidRefTarget)
    }

    /// Converts one domain bookmark or tag to its v1 wire representation.
    #[must_use]
    pub fn reference_to_wire(kind: RefKind, name: &RefName, target: &RefTarget) -> wire::Ref {
        wire::Ref {
            kind: ref_kind_to_wire(kind),
            name: name.as_str().to_owned(),
            target: Some(ref_target_to_wire(target)),
        }
    }

    /// Parses one v1 bookmark or tag.
    ///
    /// # Errors
    ///
    /// Returns [`WireError`] when any kind, name, target, or identifier is invalid.
    pub fn reference_from_wire(
        reference: &wire::Ref,
    ) -> Result<(RefKind, RefName, RefTarget), WireError> {
        Ok((
            ref_kind_from_wire(reference.kind)?,
            RefName::new(reference.name.clone()).map_err(WireError::InvalidRefName)?,
            ref_target_from_wire(
                reference
                    .target
                    .as_ref()
                    .ok_or(WireError::MissingField("ref.target"))?,
            )?,
        ))
    }

    /// Converts an atomic domain ref update to v1.
    #[must_use]
    pub fn ref_update_to_wire(update: &RefUpdate) -> wire::RefUpdate {
        wire::RefUpdate {
            kind: ref_kind_to_wire(update.kind),
            name: update.name.as_str().to_owned(),
            expected: Some(ref_target_to_wire(&update.expected)),
            target: Some(ref_target_to_wire(&update.target)),
        }
    }

    /// Parses an atomic v1 ref update.
    ///
    /// # Errors
    ///
    /// Returns [`WireError`] when any kind, name, target, or identifier is invalid.
    pub fn ref_update_from_wire(update: &wire::RefUpdate) -> Result<RefUpdate, WireError> {
        Ok(RefUpdate {
            kind: ref_kind_from_wire(update.kind)?,
            name: RefName::new(update.name.clone()).map_err(WireError::InvalidRefName)?,
            expected: ref_target_from_wire(
                update
                    .expected
                    .as_ref()
                    .ok_or(WireError::MissingField("ref_update.expected"))?,
            )?,
            target: ref_target_from_wire(
                update
                    .target
                    .as_ref()
                    .ok_or(WireError::MissingField("ref_update.target"))?,
            )?,
        })
    }

    fn ref_kind_to_wire(kind: RefKind) -> i32 {
        match kind {
            RefKind::Bookmark => wire::RefKind::Bookmark as i32,
            RefKind::Tag => wire::RefKind::Tag as i32,
        }
    }

    fn ref_kind_from_wire(kind: i32) -> Result<RefKind, WireError> {
        match wire::RefKind::try_from(kind) {
            Ok(wire::RefKind::Bookmark) => Ok(RefKind::Bookmark),
            Ok(wire::RefKind::Tag) => Ok(RefKind::Tag),
            Ok(wire::RefKind::Unspecified) | Err(_) => Err(WireError::InvalidEnum {
                field: "ref.kind",
                value: kind,
            }),
        }
    }

    /// Reports invalid or incomplete v1 wire data.
    #[derive(Debug, Error)]
    #[non_exhaustive]
    pub enum WireError {
        /// A required nested field was absent.
        #[error("missing required field {0}")]
        MissingField(&'static str),
        /// An enum contained an unknown or unspecified value.
        #[error("invalid {field} enum value {value}")]
        InvalidEnum {
            /// Field being decoded.
            field: &'static str,
            /// Unknown numeric value.
            value: i32,
        },
        /// An object identifier had an invalid digest.
        #[error("invalid object ID: {0}")]
        InvalidObjectId(#[source] InvalidObjectId),
        /// A bookmark or tag name was invalid.
        #[error("invalid reference name: {0}")]
        InvalidRefName(#[source] InvalidRefName),
        /// Alternating ref-target terms were invalid.
        #[error("invalid reference target: {0}")]
        InvalidRefTarget(#[source] InvalidRefTarget),
        /// A repeated wire field exceeded its v1 semantic limit.
        #[error("{field} contains {actual} values; the maximum is {maximum}")]
        LimitExceeded {
            /// Wire field whose count exceeded the limit.
            field: &'static str,
            /// Number of decoded values.
            actual: usize,
            /// Maximum accepted count.
            maximum: usize,
        },
    }
}

#[cfg(test)]
mod tests {
    use super::V1_MAX_REF_TARGET_TERMS;
    use super::convert::{WireError, ref_target_from_wire};
    use super::v1::{RefTarget, RefTerm, ref_term};

    #[test]
    fn ref_targets_cap_decoded_term_counts() {
        let term = RefTerm {
            value: Some(ref_term::Value::Absent(true)),
        };
        let target = RefTarget {
            terms: vec![term; V1_MAX_REF_TARGET_TERMS + 1],
        };

        assert!(matches!(
            ref_target_from_wire(&target),
            Err(WireError::LimitExceeded {
                field: "ref_target.terms",
                actual,
                maximum: V1_MAX_REF_TARGET_TERMS,
            }) if actual == V1_MAX_REF_TARGET_TERMS + 1
        ));
    }
}
