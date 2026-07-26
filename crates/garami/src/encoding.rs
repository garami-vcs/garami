use std::collections::BTreeMap;
use std::error::Error;
use std::fmt;

use prost::Message;

use crate::object::{
    Commit, CommitId, CopyHistory, CopyId, InvalidChangeId, InvalidCommit, InvalidMerge,
    InvalidObjectId, InvalidRepoPath, InvalidTree, Merge, NativeChangeId, ObjectId, ObjectKind,
    RepoPath, SecureSignature, Signature, StoredObject, Timestamp, Tree, TreeId, TreeValue,
};
use crate::protocol::v1 as wire;
use crate::state::{
    InvalidRefName, InvalidRefTarget, RefKind, RefName, RefTarget, RefUpdate, RepositoryState,
    StateId,
};

const OBJECT_METADATA_PREFIX: &[u8; 8] = b"GOBJ\0\0\0\x01";
const STATE_METADATA_PREFIX: &[u8; 8] = b"GSTA\0\0\0\x01";

#[derive(Debug)]
pub(crate) enum CodecError {
    UnsupportedVersion(&'static str),
    Decode(prost::DecodeError),
    InvalidId(InvalidObjectId),
    InvalidChangeId(InvalidChangeId),
    InvalidPath(InvalidRepoPath),
    InvalidRefName(InvalidRefName),
    InvalidRefTarget(InvalidRefTarget),
    InvalidTree(InvalidTree),
    InvalidMerge(InvalidMerge),
    InvalidCommit(InvalidCommit),
    InvalidUtf8(std::string::FromUtf8Error),
    MissingField(&'static str),
    InvalidEnum(&'static str, i32),
    KindMismatch {
        expected: ObjectKind,
        actual: ObjectKind,
    },
    DuplicateRef {
        kind: RefKind,
        name: RefName,
    },
}

impl fmt::Display for CodecError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnsupportedVersion(kind) => {
                write!(formatter, "unsupported {kind} metadata version")
            }
            Self::Decode(error) => write!(formatter, "malformed Protobuf metadata: {error}"),
            Self::InvalidId(error) => write!(formatter, "invalid object ID: {error}"),
            Self::InvalidChangeId(error) => write!(formatter, "invalid change ID: {error}"),
            Self::InvalidPath(error) => error.fmt(formatter),
            Self::InvalidRefName(error) => error.fmt(formatter),
            Self::InvalidRefTarget(error) => error.fmt(formatter),
            Self::InvalidTree(error) => error.fmt(formatter),
            Self::InvalidMerge(error) => error.fmt(formatter),
            Self::InvalidCommit(error) => error.fmt(formatter),
            Self::InvalidUtf8(error) => write!(formatter, "object is not valid UTF-8: {error}"),
            Self::MissingField(field) => write!(formatter, "missing required field {field}"),
            Self::InvalidEnum(field, value) => {
                write!(formatter, "unknown {field} enum value {value}")
            }
            Self::KindMismatch { expected, actual } => write!(
                formatter,
                "object ID kind mismatch: expected {}, got {}",
                expected.as_str(),
                actual.as_str()
            ),
            Self::DuplicateRef { kind, name } => {
                write!(formatter, "duplicate {kind:?} reference {name}")
            }
        }
    }
}

impl Error for CodecError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Decode(error) => Some(error),
            Self::InvalidId(error) => Some(error),
            Self::InvalidChangeId(error) => Some(error),
            Self::InvalidPath(error) => Some(error),
            Self::InvalidRefName(error) => Some(error),
            Self::InvalidRefTarget(error) => Some(error),
            Self::InvalidTree(error) => Some(error),
            Self::InvalidMerge(error) => Some(error),
            Self::InvalidCommit(error) => Some(error),
            Self::InvalidUtf8(error) => Some(error),
            _ => None,
        }
    }
}

impl From<prost::DecodeError> for CodecError {
    fn from(error: prost::DecodeError) -> Self {
        Self::Decode(error)
    }
}

impl From<InvalidObjectId> for CodecError {
    fn from(error: InvalidObjectId) -> Self {
        Self::InvalidId(error)
    }
}

impl From<InvalidChangeId> for CodecError {
    fn from(error: InvalidChangeId) -> Self {
        Self::InvalidChangeId(error)
    }
}

pub(crate) fn encode_object(object: &StoredObject) -> Vec<u8> {
    match object {
        StoredObject::File(bytes) => bytes.clone(),
        StoredObject::Symlink(target) => target.as_bytes().to_vec(),
        StoredObject::Tree(tree) => encode_metadata(&tree_to_wire(tree)),
        StoredObject::Commit(commit) => encode_metadata(&commit_to_wire(commit)),
        StoredObject::Copy(copy) => encode_metadata(&copy_to_wire(copy)),
    }
}

pub(crate) fn decode_object(kind: ObjectKind, bytes: Vec<u8>) -> Result<StoredObject, CodecError> {
    match kind {
        ObjectKind::File => Ok(StoredObject::File(bytes)),
        ObjectKind::Symlink => String::from_utf8(bytes)
            .map(StoredObject::Symlink)
            .map_err(CodecError::InvalidUtf8),
        ObjectKind::Tree => {
            let message = decode_metadata::<wire::Tree>(&bytes, OBJECT_METADATA_PREFIX, "object")?;
            Ok(StoredObject::Tree(tree_from_wire(message)?))
        }
        ObjectKind::Commit => {
            let message =
                decode_metadata::<wire::Commit>(&bytes, OBJECT_METADATA_PREFIX, "object")?;
            Ok(StoredObject::Commit(Box::new(commit_from_wire(message)?)))
        }
        ObjectKind::Copy => {
            let message =
                decode_metadata::<wire::CopyHistory>(&bytes, OBJECT_METADATA_PREFIX, "object")?;
            Ok(StoredObject::Copy(copy_from_wire(message)?))
        }
    }
}

pub(crate) fn encode_state(state: &RepositoryState) -> Vec<u8> {
    let message = state_to_wire(state);
    let mut bytes = Vec::with_capacity(STATE_METADATA_PREFIX.len() + message.encoded_len());
    bytes.extend_from_slice(STATE_METADATA_PREFIX);
    message
        .encode(&mut bytes)
        .expect("encoding a Prost message into Vec cannot fail");
    bytes
}

pub(crate) fn decode_state(bytes: &[u8]) -> Result<RepositoryState, CodecError> {
    let message = decode_metadata::<wire::RepositoryState>(bytes, STATE_METADATA_PREFIX, "state")?;
    state_from_wire(message)
}

fn encode_metadata(message: &impl Message) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(OBJECT_METADATA_PREFIX.len() + message.encoded_len());
    bytes.extend_from_slice(OBJECT_METADATA_PREFIX);
    message
        .encode(&mut bytes)
        .expect("encoding a Prost message into Vec cannot fail");
    bytes
}

fn decode_metadata<M: Message + Default>(
    bytes: &[u8],
    prefix: &[u8],
    kind: &'static str,
) -> Result<M, CodecError> {
    let payload = bytes
        .strip_prefix(prefix)
        .ok_or(CodecError::UnsupportedVersion(kind))?;
    Ok(M::decode(payload)?)
}

fn object_id_to_wire(id: ObjectId) -> wire::ObjectId {
    wire::ObjectId {
        kind: i32::from(id.kind().code()),
        digest: id.as_bytes().to_vec(),
    }
}

fn object_id_from_wire(id: wire::ObjectId) -> Result<ObjectId, CodecError> {
    let code =
        u8::try_from(id.kind).map_err(|_| CodecError::InvalidEnum("object kind", id.kind))?;
    let kind =
        ObjectKind::from_code(code).ok_or(CodecError::InvalidEnum("object kind", id.kind))?;
    Ok(ObjectId::from_bytes(kind, id.digest)?)
}

fn expect_kind(id: wire::ObjectId, expected: ObjectKind) -> Result<ObjectId, CodecError> {
    let id = object_id_from_wire(id)?;
    if id.kind() != expected {
        return Err(CodecError::KindMismatch {
            expected,
            actual: id.kind(),
        });
    }
    Ok(id)
}

fn tree_value_to_wire(value: &TreeValue) -> wire::TreeValue {
    use wire::tree_value::Value;

    let value = match value {
        TreeValue::File {
            id,
            executable,
            copy_id,
        } => Value::File(wire::FileValue {
            id: Some(object_id_to_wire(ObjectId::File(*id))),
            executable: *executable,
            copy_id: copy_id
                .as_ref()
                .map_or_else(Vec::new, |id| id.as_bytes().to_vec()),
        }),
        TreeValue::Symlink(id) => Value::SymlinkId(object_id_to_wire(ObjectId::Symlink(*id))),
        TreeValue::Tree(id) => Value::TreeId(object_id_to_wire(ObjectId::Tree(*id))),
        TreeValue::GitSubmodule(id) => Value::GitSubmodule(id.clone()),
    };
    wire::TreeValue { value: Some(value) }
}

fn tree_value_from_wire(value: wire::TreeValue) -> Result<TreeValue, CodecError> {
    use wire::tree_value::Value;

    match value
        .value
        .ok_or(CodecError::MissingField("tree_value.value"))?
    {
        Value::File(file) => {
            let id = file.id.ok_or(CodecError::MissingField("file.id"))?;
            let ObjectId::File(id) = expect_kind(id, ObjectKind::File)? else {
                unreachable!("expect_kind checked file kind")
            };
            Ok(TreeValue::File {
                id,
                executable: file.executable,
                copy_id: if file.copy_id.is_empty() {
                    None
                } else {
                    Some(CopyId::from_bytes(file.copy_id)?)
                },
            })
        }
        Value::SymlinkId(id) => {
            let ObjectId::Symlink(id) = expect_kind(id, ObjectKind::Symlink)? else {
                unreachable!("expect_kind checked symlink kind")
            };
            Ok(TreeValue::Symlink(id))
        }
        Value::TreeId(id) => {
            let ObjectId::Tree(id) = expect_kind(id, ObjectKind::Tree)? else {
                unreachable!("expect_kind checked tree kind")
            };
            Ok(TreeValue::Tree(id))
        }
        Value::GitSubmodule(id) => Ok(TreeValue::GitSubmodule(id)),
    }
}

fn tree_to_wire(tree: &Tree) -> wire::Tree {
    wire::Tree {
        entries: tree
            .entries()
            .iter()
            .map(|(name, value)| wire::TreeEntry {
                name: name.clone(),
                value: Some(tree_value_to_wire(value)),
            })
            .collect(),
    }
}

fn tree_from_wire(tree: wire::Tree) -> Result<Tree, CodecError> {
    let entries = tree
        .entries
        .into_iter()
        .map(|entry| {
            let value = entry
                .value
                .ok_or(CodecError::MissingField("tree_entry.value"))?;
            Ok((entry.name, tree_value_from_wire(value)?))
        })
        .collect::<Result<Vec<_>, CodecError>>()?;
    Tree::from_sorted_entries(entries).map_err(CodecError::InvalidTree)
}

fn object_merge_to_wire(merge: &Merge<TreeId>) -> wire::ObjectIdMerge {
    wire::ObjectIdMerge {
        removes: merge
            .removes()
            .copied()
            .map(ObjectId::Tree)
            .map(object_id_to_wire)
            .collect(),
        adds: merge
            .adds()
            .copied()
            .map(ObjectId::Tree)
            .map(object_id_to_wire)
            .collect(),
    }
}

fn object_merge_from_wire(merge: wire::ObjectIdMerge) -> Result<Merge<TreeId>, CodecError> {
    let convert = |id| {
        let ObjectId::Tree(id) = expect_kind(id, ObjectKind::Tree)? else {
            unreachable!("expect_kind checked tree kind")
        };
        Ok(id)
    };
    let removes = merge
        .removes
        .into_iter()
        .map(convert)
        .collect::<Result<Vec<_>, CodecError>>()?;
    let adds = merge
        .adds
        .into_iter()
        .map(convert)
        .collect::<Result<Vec<_>, CodecError>>()?;
    Merge::from_removes_adds(removes, adds).map_err(CodecError::InvalidMerge)
}

fn string_merge_to_wire(merge: &Merge<String>) -> wire::StringMerge {
    wire::StringMerge {
        removes: merge.removes().cloned().collect(),
        adds: merge.adds().cloned().collect(),
    }
}

fn string_merge_from_wire(merge: wire::StringMerge) -> Result<Merge<String>, CodecError> {
    Merge::from_removes_adds(merge.removes, merge.adds).map_err(CodecError::InvalidMerge)
}

fn timestamp_to_wire(timestamp: Timestamp) -> wire::Timestamp {
    wire::Timestamp {
        millis_since_epoch: timestamp.millis_since_epoch,
        tz_offset_minutes: timestamp.tz_offset_minutes,
    }
}

fn timestamp_from_wire(timestamp: wire::Timestamp) -> Timestamp {
    Timestamp {
        millis_since_epoch: timestamp.millis_since_epoch,
        tz_offset_minutes: timestamp.tz_offset_minutes,
    }
}

fn signature_to_wire(signature: &Signature) -> wire::Signature {
    wire::Signature {
        name: signature.name.clone(),
        email: signature.email.clone(),
        timestamp: Some(timestamp_to_wire(signature.timestamp)),
    }
}

fn signature_from_wire(signature: wire::Signature) -> Result<Signature, CodecError> {
    Ok(Signature {
        name: signature.name,
        email: signature.email,
        timestamp: timestamp_from_wire(
            signature
                .timestamp
                .ok_or(CodecError::MissingField("signature.timestamp"))?,
        ),
    })
}

fn commit_to_wire(commit: &Commit) -> wire::Commit {
    wire::Commit {
        parents: commit
            .parents
            .iter()
            .map(|id| id.as_bytes().to_vec())
            .collect(),
        root_tree: Some(object_merge_to_wire(&commit.root_tree)),
        change_id: commit.change_id.as_bytes().to_vec(),
        description: commit.description.clone(),
        author: Some(signature_to_wire(&commit.author)),
        committer: Some(signature_to_wire(&commit.committer)),
        predecessor_ids: commit
            .predecessors
            .iter()
            .map(|id| id.as_bytes().to_vec())
            .collect(),
        secure_signature: commit
            .secure_signature
            .as_ref()
            .map(|signature| wire::SecureSignature {
                data: signature.data.clone(),
                signature: signature.signature.clone(),
            }),
        conflict_labels: Some(string_merge_to_wire(&commit.conflict_labels)),
    }
}

fn commit_from_wire(commit: wire::Commit) -> Result<Commit, CodecError> {
    let commit = Commit {
        parents: commit
            .parents
            .into_iter()
            .map(CommitId::from_bytes)
            .collect::<Result<Vec<_>, _>>()?,
        predecessors: commit
            .predecessor_ids
            .into_iter()
            .map(CommitId::from_bytes)
            .collect::<Result<Vec<_>, _>>()?,
        root_tree: object_merge_from_wire(
            commit
                .root_tree
                .ok_or(CodecError::MissingField("commit.root_tree"))?,
        )?,
        conflict_labels: string_merge_from_wire(
            commit
                .conflict_labels
                .ok_or(CodecError::MissingField("commit.conflict_labels"))?,
        )?,
        change_id: NativeChangeId::from_bytes(commit.change_id)?,
        description: commit.description,
        author: signature_from_wire(
            commit
                .author
                .ok_or(CodecError::MissingField("commit.author"))?,
        )?,
        committer: signature_from_wire(
            commit
                .committer
                .ok_or(CodecError::MissingField("commit.committer"))?,
        )?,
        secure_signature: commit.secure_signature.map(|signature| SecureSignature {
            data: signature.data,
            signature: signature.signature,
        }),
    };
    commit.validate().map_err(CodecError::InvalidCommit)?;
    Ok(commit)
}

fn copy_to_wire(copy: &CopyHistory) -> wire::CopyHistory {
    wire::CopyHistory {
        current_path: copy.current_path.as_str().to_owned(),
        parents: copy
            .parents
            .iter()
            .map(|id| id.as_bytes().to_vec())
            .collect(),
        salt: copy.salt.clone(),
    }
}

fn copy_from_wire(copy: wire::CopyHistory) -> Result<CopyHistory, CodecError> {
    Ok(CopyHistory {
        current_path: RepoPath::new(copy.current_path).map_err(CodecError::InvalidPath)?,
        parents: copy
            .parents
            .into_iter()
            .map(CopyId::from_bytes)
            .collect::<Result<Vec<_>, _>>()?,
        salt: copy.salt,
    })
}

fn ref_kind_to_wire(kind: RefKind) -> i32 {
    match kind {
        RefKind::Bookmark => 1,
        RefKind::Tag => 2,
    }
}

fn ref_kind_from_wire(kind: i32) -> Result<RefKind, CodecError> {
    match kind {
        1 => Ok(RefKind::Bookmark),
        2 => Ok(RefKind::Tag),
        value => Err(CodecError::InvalidEnum("reference kind", value)),
    }
}

fn ref_target_to_wire(target: &RefTarget) -> wire::RefTarget {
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

fn ref_target_from_wire(target: wire::RefTarget) -> Result<RefTarget, CodecError> {
    let terms = target
        .terms
        .into_iter()
        .map(|term| match term.value {
            Some(wire::ref_term::Value::CommitId(id)) => CommitId::from_bytes(id)
                .map(Some)
                .map_err(CodecError::InvalidId),
            Some(wire::ref_term::Value::Absent(true)) => Ok(None),
            Some(wire::ref_term::Value::Absent(false)) | None => {
                Err(CodecError::MissingField("ref_target.terms.value"))
            }
        })
        .collect::<Result<Vec<_>, _>>()?;
    RefTarget::from_terms(terms).map_err(CodecError::InvalidRefTarget)
}

fn ref_to_wire(kind: RefKind, name: &RefName, target: &RefTarget) -> wire::Ref {
    wire::Ref {
        kind: ref_kind_to_wire(kind),
        name: name.as_str().to_owned(),
        target: Some(ref_target_to_wire(target)),
    }
}

fn ref_from_wire(reference: wire::Ref) -> Result<(RefKind, RefName, RefTarget), CodecError> {
    Ok((
        ref_kind_from_wire(reference.kind)?,
        RefName::new(reference.name).map_err(CodecError::InvalidRefName)?,
        ref_target_from_wire(
            reference
                .target
                .ok_or(CodecError::MissingField("ref.target"))?,
        )?,
    ))
}

fn update_to_wire(update: &RefUpdate) -> wire::RefUpdate {
    wire::RefUpdate {
        kind: ref_kind_to_wire(update.kind),
        name: update.name.as_str().to_owned(),
        expected: Some(ref_target_to_wire(&update.expected)),
        target: Some(ref_target_to_wire(&update.target)),
    }
}

fn update_from_wire(update: wire::RefUpdate) -> Result<RefUpdate, CodecError> {
    Ok(RefUpdate {
        kind: ref_kind_from_wire(update.kind)?,
        name: RefName::new(update.name).map_err(CodecError::InvalidRefName)?,
        expected: ref_target_from_wire(
            update
                .expected
                .ok_or(CodecError::MissingField("ref_update.expected"))?,
        )?,
        target: ref_target_from_wire(
            update
                .target
                .ok_or(CodecError::MissingField("ref_update.target"))?,
        )?,
    })
}

fn state_to_wire(state: &RepositoryState) -> wire::RepositoryState {
    wire::RepositoryState {
        parent_state_id: state
            .parent
            .map(|id| id.as_bytes().to_vec())
            .unwrap_or_default(),
        bookmarks: state
            .bookmarks
            .iter()
            .map(|(name, target)| ref_to_wire(RefKind::Bookmark, name, target))
            .collect(),
        tags: state
            .tags
            .iter()
            .map(|(name, target)| ref_to_wire(RefKind::Tag, name, target))
            .collect(),
        request_id: state.request_id.clone(),
        request_digest: state.request_digest.to_vec(),
        actor_did: state.actor_did.clone(),
        committed_at: Some(timestamp_to_wire(state.committed_at)),
        delta: state.delta.iter().map(update_to_wire).collect(),
    }
}

fn state_from_wire(state: wire::RepositoryState) -> Result<RepositoryState, CodecError> {
    let parent = if state.parent_state_id.is_empty() {
        None
    } else {
        Some(StateId::from_bytes(state.parent_state_id)?)
    };
    let bookmarks = collect_refs(RefKind::Bookmark, state.bookmarks)?;
    let tags = collect_refs(RefKind::Tag, state.tags)?;
    let digest_bytes = state.request_digest;
    let request_digest = digest_bytes.as_slice().try_into().map_err(|_| {
        CodecError::InvalidId(InvalidObjectId::InvalidLength {
            actual: digest_bytes.len(),
        })
    })?;
    Ok(RepositoryState {
        parent,
        bookmarks,
        tags,
        request_id: state.request_id,
        request_digest,
        actor_did: state.actor_did,
        committed_at: timestamp_from_wire(
            state
                .committed_at
                .ok_or(CodecError::MissingField("repository_state.committed_at"))?,
        ),
        delta: state
            .delta
            .into_iter()
            .map(update_from_wire)
            .collect::<Result<Vec<_>, _>>()?,
    })
}

fn collect_refs(
    expected_kind: RefKind,
    refs: Vec<wire::Ref>,
) -> Result<BTreeMap<RefName, RefTarget>, CodecError> {
    let mut result = BTreeMap::new();
    for reference in refs {
        let (kind, name, target) = ref_from_wire(reference)?;
        if kind != expected_kind {
            return Err(CodecError::InvalidEnum(
                "reference namespace",
                ref_kind_to_wire(kind),
            ));
        }
        if result.insert(name.clone(), target).is_some() {
            return Err(CodecError::DuplicateRef { kind, name });
        }
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::{decode_object, decode_state, encode_object, encode_state};
    use crate::object::{
        Commit, CopyHistory, Merge, NativeChangeId, ObjectId, RepoPath, Signature, StoredObject,
        Timestamp, Tree, TreeValue,
    };
    use crate::state::{RefName, RefTarget, RepositoryState};
    use std::collections::BTreeMap;

    fn signature() -> Signature {
        Signature {
            name: "Test".to_owned(),
            email: "test@example.com".to_owned(),
            timestamp: Timestamp {
                millis_since_epoch: 42,
                tz_offset_minutes: 60,
            },
        }
    }

    #[test]
    fn every_metadata_object_round_trips() {
        let file = StoredObject::File(b"content".to_vec());
        let ObjectId::File(file_id) = file.id() else {
            unreachable!()
        };
        let copy = StoredObject::Copy(CopyHistory {
            current_path: RepoPath::new("src/lib.rs").expect("valid path"),
            parents: vec![],
            salt: vec![7],
        });
        let ObjectId::Copy(copy_id) = copy.id() else {
            unreachable!()
        };
        let tree = StoredObject::Tree(
            Tree::new(vec![(
                "lib.rs".to_owned(),
                TreeValue::File {
                    id: file_id,
                    executable: false,
                    copy_id: Some(copy_id),
                },
            )])
            .expect("valid tree"),
        );
        let ObjectId::Tree(tree_id) = tree.id() else {
            unreachable!()
        };
        let commit = StoredObject::Commit(Box::new(Commit {
            parents: vec![],
            predecessors: vec![],
            root_tree: Merge::resolved(tree_id),
            conflict_labels: Merge::resolved(String::new()),
            change_id: NativeChangeId::from_bytes_exact([9; 16]),
            description: "round trip".to_owned(),
            author: signature(),
            committer: signature(),
            secure_signature: None,
        }));
        let symlink = StoredObject::Symlink("target".to_owned());

        for object in [file, copy, tree, commit, symlink] {
            let decoded = decode_object(object.kind(), encode_object(&object)).expect("decode");
            assert_eq!(decoded, object);
        }
    }

    #[test]
    fn placeholder_copy_identity_round_trips_as_empty_wire_bytes() {
        let file_id = crate::FileId::from_digest([7; 64]);
        let tree = StoredObject::Tree(
            Tree::new(vec![(
                "new-file".to_owned(),
                TreeValue::File {
                    id: file_id,
                    executable: false,
                    copy_id: None,
                },
            )])
            .expect("valid tree"),
        );

        let decoded =
            decode_object(tree.kind(), encode_object(&tree)).expect("decode placeholder tree");

        assert_eq!(decoded, tree);
    }

    #[test]
    fn repository_state_round_trips() {
        let conflicted = RefTarget::from_terms(vec![
            Some(crate::CommitId::from_digest([5; 64])),
            None,
            Some(crate::CommitId::from_digest([6; 64])),
        ])
        .expect("valid delete-versus-move conflict");
        let state = RepositoryState {
            parent: None,
            bookmarks: BTreeMap::from([(
                RefName::new("main").expect("valid name"),
                RefTarget::normal(crate::CommitId::from_digest([1; 64])),
            )]),
            tags: BTreeMap::from([(RefName::new("conflicted").expect("valid name"), conflicted)]),
            request_id: vec![2],
            request_digest: [3; 64],
            actor_did: "did:plc:test".to_owned(),
            committed_at: Timestamp {
                millis_since_epoch: 4,
                tz_offset_minutes: 0,
            },
            delta: vec![],
        };

        assert_eq!(decode_state(&encode_state(&state)).expect("decode"), state);
    }

    #[test]
    fn malformed_metadata_is_rejected_without_panicking() {
        let error = decode_object(crate::ObjectKind::Tree, b"not protobuf".to_vec())
            .expect_err("bad version must fail");
        assert!(error.to_string().contains("version"));
    }
}
