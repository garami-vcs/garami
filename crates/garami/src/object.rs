//! Native Jujutsu object values and typed semantic identifiers.

use std::error::Error;
use std::fmt;
use std::str::FromStr;

use blake2::digest::Update;

use crate::content_hash::{ContentHash, blake2b_hash, raw_blake2b_hash};

/// The byte length of every v1 native semantic identifier.
pub const ID_LENGTH: usize = 64;

/// The byte length of v1 Jujutsu change identifiers.
pub const CHANGE_ID_LENGTH: usize = 16;

/// Reports an invalid v1 native identifier.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum InvalidObjectId {
    /// The identifier had a length other than 64 bytes.
    InvalidLength {
        /// The actual byte length.
        actual: usize,
    },
    /// The hexadecimal representation was malformed.
    InvalidHex,
}

impl fmt::Display for InvalidObjectId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidLength { actual } => {
                write!(
                    formatter,
                    "native object ID must be {ID_LENGTH} bytes, got {actual}"
                )
            }
            Self::InvalidHex => formatter.write_str("native object ID must be hexadecimal"),
        }
    }
}

impl Error for InvalidObjectId {}

macro_rules! id_type {
    ($(#[$attribute:meta])* $name:ident) => {
        $(#[$attribute])*
        #[derive(Clone, Copy, Eq, Hash, Ord, PartialEq, PartialOrd)]
        pub struct $name([u8; ID_LENGTH]);

        impl $name {
            /// Creates an identifier from its exact v1 digest.
            #[must_use]
            pub const fn from_digest(digest: [u8; ID_LENGTH]) -> Self {
                Self(digest)
            }

            /// Parses an identifier from bytes.
            ///
            /// # Errors
            ///
            /// Returns [`InvalidObjectId`] unless `bytes` contains exactly 64 bytes.
            pub fn from_bytes(bytes: impl AsRef<[u8]>) -> Result<Self, InvalidObjectId> {
                let bytes = bytes.as_ref();
                let digest = bytes.try_into().map_err(|_| InvalidObjectId::InvalidLength {
                    actual: bytes.len(),
                })?;
                Ok(Self(digest))
            }

            /// Returns the 64-byte digest.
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

        impl ContentHash for $name {
            fn hash(&self, state: &mut impl Update) {
                self.0.as_slice().hash(state);
            }
        }

        impl fmt::Debug for $name {
            fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.debug_tuple(stringify!($name)).field(&self.hex()).finish()
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.pad(&self.hex())
            }
        }

        impl FromStr for $name {
            type Err = InvalidObjectId;

            fn from_str(value: &str) -> Result<Self, Self::Err> {
                let bytes = hex::decode(value).map_err(|_| InvalidObjectId::InvalidHex)?;
                Self::from_bytes(bytes)
            }
        }
    };
}

id_type!(
    /// Identifies raw file content.
    FileId
);
id_type!(
    /// Identifies a UTF-8 symbolic-link target.
    SymlinkId
);
id_type!(
    /// Identifies a sorted native tree.
    TreeId
);
id_type!(
    /// Identifies a native commit.
    CommitId
);
id_type!(
    /// Identifies a copy-history node.
    CopyId
);
/// Identifies a Jujutsu change independently of commit rewrites.
///
/// Change IDs are stable identity carried inside commits rather than content-addressed object IDs,
/// so v1 follows Jujutsu's current simple backend and stores 16 bytes.
#[derive(Clone, Copy, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct NativeChangeId([u8; CHANGE_ID_LENGTH]);

impl NativeChangeId {
    /// Creates an identifier from its exact v1 bytes.
    #[must_use]
    pub const fn from_bytes_exact(bytes: [u8; CHANGE_ID_LENGTH]) -> Self {
        Self(bytes)
    }

    /// Parses a change identifier from bytes.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidChangeId`] unless `bytes` contains exactly 16 bytes.
    pub fn from_bytes(bytes: impl AsRef<[u8]>) -> Result<Self, InvalidChangeId> {
        let bytes = bytes.as_ref();
        let value = bytes.try_into().map_err(|_| InvalidChangeId {
            actual: bytes.len(),
        })?;
        Ok(Self(value))
    }

    /// Returns the 16 identifier bytes.
    #[must_use]
    pub const fn as_bytes(&self) -> &[u8; CHANGE_ID_LENGTH] {
        &self.0
    }

    /// Returns the lowercase hexadecimal representation.
    #[must_use]
    pub fn hex(&self) -> String {
        hex::encode(self.0)
    }
}

impl ContentHash for NativeChangeId {
    fn hash(&self, state: &mut impl Update) {
        self.0.as_slice().hash(state);
    }
}

impl fmt::Debug for NativeChangeId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_tuple("NativeChangeId")
            .field(&self.hex())
            .finish()
    }
}

impl fmt::Display for NativeChangeId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.pad(&self.hex())
    }
}

/// Reports a change identifier with a length other than 16 bytes.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct InvalidChangeId {
    /// Actual byte length.
    pub actual: usize,
}

impl fmt::Display for InvalidChangeId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "native change ID must be {CHANGE_ID_LENGTH} bytes, got {}",
            self.actual
        )
    }
}

impl Error for InvalidChangeId {}

/// The type of an immutable native object.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum ObjectKind {
    /// Raw file bytes.
    File,
    /// A UTF-8 symbolic-link target.
    Symlink,
    /// A sorted directory tree.
    Tree,
    /// A commit and its metadata.
    Commit,
    /// A copy-history node.
    Copy,
}

impl ObjectKind {
    /// Returns the maximum v1 encoded size for this object kind.
    ///
    /// File bodies have no format-level limit because repositories stream them and services
    /// negotiate their own transfer limit. Symlink targets and structured metadata must fit in
    /// memory when converted into the current domain model, so v1 gives them fixed bounds.
    #[must_use]
    pub const fn v1_encoded_size_limit(self) -> Option<u64> {
        const MEBIBYTE: u64 = 1024 * 1024;

        match self {
            Self::File => None,
            Self::Symlink => Some(2 * MEBIBYTE),
            Self::Tree => Some(4 * MEBIBYTE),
            Self::Commit | Self::Copy => Some(MEBIBYTE),
        }
    }

    /// Returns the stable directory and archive name for this object kind.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::File => "file",
            Self::Symlink => "symlink",
            Self::Tree => "tree",
            Self::Commit => "commit",
            Self::Copy => "copy",
        }
    }

    /// Returns the stable v1 numeric representation.
    #[must_use]
    pub const fn code(self) -> u8 {
        match self {
            Self::File => 1,
            Self::Symlink => 2,
            Self::Tree => 3,
            Self::Commit => 4,
            Self::Copy => 5,
        }
    }

    /// Parses the stable v1 numeric representation.
    #[must_use]
    pub const fn from_code(code: u8) -> Option<Self> {
        match code {
            1 => Some(Self::File),
            2 => Some(Self::Symlink),
            3 => Some(Self::Tree),
            4 => Some(Self::Commit),
            5 => Some(Self::Copy),
            _ => None,
        }
    }
}

/// A typed native object identifier.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum ObjectId {
    /// Raw file bytes.
    File(FileId),
    /// A symbolic-link target.
    Symlink(SymlinkId),
    /// A tree.
    Tree(TreeId),
    /// A commit.
    Commit(CommitId),
    /// A copy-history node.
    Copy(CopyId),
}

impl ObjectId {
    /// Returns the object's type.
    #[must_use]
    pub const fn kind(self) -> ObjectKind {
        match self {
            Self::File(_) => ObjectKind::File,
            Self::Symlink(_) => ObjectKind::Symlink,
            Self::Tree(_) => ObjectKind::Tree,
            Self::Commit(_) => ObjectKind::Commit,
            Self::Copy(_) => ObjectKind::Copy,
        }
    }

    /// Returns the semantic digest bytes.
    #[must_use]
    pub const fn as_bytes(&self) -> &[u8; ID_LENGTH] {
        match self {
            Self::File(id) => id.as_bytes(),
            Self::Symlink(id) => id.as_bytes(),
            Self::Tree(id) => id.as_bytes(),
            Self::Commit(id) => id.as_bytes(),
            Self::Copy(id) => id.as_bytes(),
        }
    }

    /// Returns the lowercase hexadecimal digest.
    #[must_use]
    pub fn hex(&self) -> String {
        hex::encode(self.as_bytes())
    }

    /// Creates an identifier of `kind` from a semantic digest.
    #[must_use]
    pub const fn from_digest(kind: ObjectKind, digest: [u8; ID_LENGTH]) -> Self {
        match kind {
            ObjectKind::File => Self::File(FileId::from_digest(digest)),
            ObjectKind::Symlink => Self::Symlink(SymlinkId::from_digest(digest)),
            ObjectKind::Tree => Self::Tree(TreeId::from_digest(digest)),
            ObjectKind::Commit => Self::Commit(CommitId::from_digest(digest)),
            ObjectKind::Copy => Self::Copy(CopyId::from_digest(digest)),
        }
    }

    /// Parses an identifier of `kind` from bytes.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidObjectId`] unless `bytes` contains exactly 64 bytes.
    pub fn from_bytes(kind: ObjectKind, bytes: impl AsRef<[u8]>) -> Result<Self, InvalidObjectId> {
        let bytes = bytes.as_ref();
        let digest = bytes
            .try_into()
            .map_err(|_| InvalidObjectId::InvalidLength {
                actual: bytes.len(),
            })?;
        Ok(Self::from_digest(kind, digest))
    }
}

/// A validated repository-relative path.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct RepoPath(String);

impl RepoPath {
    /// Creates a repository-relative path.
    ///
    /// The empty path denotes the root. Other paths must not start or end with `/` and must not
    /// contain an empty component.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidRepoPath`] when the path is not in Jujutsu's internal path form.
    pub fn new(value: impl Into<String>) -> Result<Self, InvalidRepoPath> {
        let value = value.into();
        if value.starts_with('/') || value.ends_with('/') || value.contains("//") {
            return Err(InvalidRepoPath(value));
        }
        Ok(Self(value))
    }

    /// Returns the internal slash-separated representation.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl ContentHash for RepoPath {
    fn hash(&self, state: &mut impl Update) {
        self.0.hash(state);
    }
}

impl fmt::Display for RepoPath {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

/// Reports an invalid repository-relative path.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct InvalidRepoPath(String);

impl fmt::Display for InvalidRepoPath {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "invalid repository-relative path {:?}", self.0)
    }
}

impl Error for InvalidRepoPath {}

/// A generic merge whose terms alternate add, remove, add.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct Merge<T> {
    terms: Vec<T>,
}

impl<T> Merge<T> {
    /// Creates a resolved merge.
    #[must_use]
    pub fn resolved(value: T) -> Self {
        Self { terms: vec![value] }
    }

    /// Creates a merge from alternating add, remove, add terms.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidMerge`] unless the number of terms is non-zero and odd.
    pub fn from_terms(terms: Vec<T>) -> Result<Self, InvalidMerge> {
        if terms.is_empty() || terms.len() % 2 == 0 {
            return Err(InvalidMerge { terms: terms.len() });
        }
        Ok(Self { terms })
    }

    /// Creates a merge from negative and positive terms.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidMerge`] unless there is exactly one more add than remove.
    pub fn from_removes_adds(removes: Vec<T>, adds: Vec<T>) -> Result<Self, InvalidMerge> {
        if adds.len() != removes.len() + 1 {
            return Err(InvalidMerge {
                terms: removes.len() + adds.len(),
            });
        }
        let mut terms = Vec::with_capacity(removes.len() + adds.len());
        let mut removes = removes.into_iter();
        let mut adds = adds.into_iter();
        let Some(first_add) = adds.next() else {
            return Err(InvalidMerge { terms: 0 });
        };
        terms.push(first_add);
        for (remove, add) in removes.by_ref().zip(adds) {
            terms.push(remove);
            terms.push(add);
        }
        Ok(Self { terms })
    }

    /// Returns all alternating add, remove, add terms.
    #[must_use]
    pub fn terms(&self) -> &[T] {
        &self.terms
    }

    /// Returns the resolved value, or `None` for a conflict.
    #[must_use]
    pub fn as_resolved(&self) -> Option<&T> {
        (self.terms.len() == 1).then(|| &self.terms[0])
    }

    /// Returns the negative terms.
    #[must_use]
    pub fn removes(&self) -> impl ExactSizeIterator<Item = &T> {
        self.terms[1..].iter().step_by(2)
    }

    /// Returns the positive terms.
    #[must_use]
    pub fn adds(&self) -> impl ExactSizeIterator<Item = &T> {
        self.terms.iter().step_by(2)
    }
}

impl<T: ContentHash> ContentHash for Merge<T> {
    fn hash(&self, state: &mut impl Update) {
        self.terms.hash(state);
    }
}

/// Reports an invalid merge term count.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct InvalidMerge {
    terms: usize,
}

impl fmt::Display for InvalidMerge {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "a merge must contain an odd, non-zero number of terms, got {}",
            self.terms
        )
    }
}

impl Error for InvalidMerge {}

/// A timestamp with millisecond precision and a timezone offset in minutes.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct Timestamp {
    /// Milliseconds since the Unix epoch.
    pub millis_since_epoch: i64,
    /// Timezone offset in minutes.
    pub tz_offset_minutes: i32,
}

impl ContentHash for Timestamp {
    fn hash(&self, state: &mut impl Update) {
        self.millis_since_epoch.hash(state);
        self.tz_offset_minutes.hash(state);
    }
}

/// Identifies a person or entity at a point in time.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct Signature {
    /// Display name.
    pub name: String,
    /// Email address.
    pub email: String,
    /// Authorship or commit time.
    pub timestamp: Timestamp,
}

impl ContentHash for Signature {
    fn hash(&self, state: &mut impl Update) {
        self.name.hash(state);
        self.email.hash(state);
        self.timestamp.hash(state);
    }
}

/// A cryptographic signature and the exact bytes that were signed.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct SecureSignature {
    /// The exact signed bytes.
    pub data: Vec<u8>,
    /// The signature bytes.
    pub signature: Vec<u8>,
}

impl ContentHash for SecureSignature {
    fn hash(&self, state: &mut impl Update) {
        self.data.hash(state);
        self.signature.hash(state);
    }
}

/// A value stored at a path in a tree.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub enum TreeValue {
    /// A regular or executable file and its copy identity.
    File {
        /// File content.
        id: FileId,
        /// Whether the file is executable.
        executable: bool,
        /// The file incarnation's copy history, or `None` for jj's placeholder copy ID.
        copy_id: Option<CopyId>,
    },
    /// A symbolic link.
    Symlink(SymlinkId),
    /// A child directory.
    Tree(TreeId),
    /// An opaque Git submodule commit identifier.
    GitSubmodule(Vec<u8>),
}

impl ContentHash for TreeValue {
    fn hash(&self, state: &mut impl Update) {
        match self {
            Self::File {
                id,
                executable,
                copy_id,
            } => {
                0_u32.hash(state);
                id.hash(state);
                executable.hash(state);
                match copy_id {
                    Some(copy_id) => copy_id.hash(state),
                    None => <[u8] as ContentHash>::hash(&[], state),
                }
            }
            Self::Symlink(id) => {
                1_u32.hash(state);
                id.hash(state);
            }
            Self::Tree(id) => {
                2_u32.hash(state);
                id.hash(state);
            }
            Self::GitSubmodule(id) => {
                3_u32.hash(state);
                id.hash(state);
            }
        }
    }
}

/// A sorted native directory tree.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Tree {
    entries: Vec<(String, TreeValue)>,
}

impl Tree {
    /// Creates a tree, sorting its entries by name.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidTree`] for an empty or slash-containing name, or a duplicate name.
    pub fn new(mut entries: Vec<(String, TreeValue)>) -> Result<Self, InvalidTree> {
        entries.sort_by(|left, right| left.0.cmp(&right.0));
        for (index, (name, _)) in entries.iter().enumerate() {
            if name.is_empty() || name.contains('/') {
                return Err(InvalidTree::InvalidName(name.clone()));
            }
            if index > 0 && entries[index - 1].0 == *name {
                return Err(InvalidTree::DuplicateName(name.clone()));
            }
        }
        Ok(Self { entries })
    }

    /// Creates a tree from entries that must already be strictly sorted by name.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidTree`] when names are invalid, duplicate, or out of order.
    pub fn from_sorted_entries(entries: Vec<(String, TreeValue)>) -> Result<Self, InvalidTree> {
        for (index, (name, _)) in entries.iter().enumerate() {
            if name.is_empty() || name.contains('/') {
                return Err(InvalidTree::InvalidName(name.clone()));
            }
            if index > 0 {
                match entries[index - 1].0.cmp(name) {
                    std::cmp::Ordering::Equal => {
                        return Err(InvalidTree::DuplicateName(name.clone()));
                    }
                    std::cmp::Ordering::Greater => return Err(InvalidTree::Unsorted),
                    std::cmp::Ordering::Less => {}
                }
            }
        }
        Ok(Self { entries })
    }

    /// Returns the direct entries in stable name order.
    #[must_use]
    pub fn entries(&self) -> &[(String, TreeValue)] {
        &self.entries
    }

    /// Returns the entry named `name`.
    #[must_use]
    pub fn value(&self, name: &str) -> Option<&TreeValue> {
        self.entries
            .binary_search_by(|(candidate, _)| candidate.as_str().cmp(name))
            .ok()
            .map(|index| &self.entries[index].1)
    }
}

impl ContentHash for Tree {
    fn hash(&self, state: &mut impl Update) {
        self.entries.hash(state);
    }
}

/// Reports invalid tree ordering or names.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum InvalidTree {
    /// A basename was empty or contained `/`.
    InvalidName(String),
    /// A basename appeared more than once.
    DuplicateName(String),
    /// Entries were not in lexical order.
    Unsorted,
}

impl fmt::Display for InvalidTree {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidName(name) => write!(formatter, "invalid tree entry name {name:?}"),
            Self::DuplicateName(name) => write!(formatter, "duplicate tree entry name {name:?}"),
            Self::Unsorted => formatter.write_str("tree entries must be sorted by name"),
        }
    }
}

impl Error for InvalidTree {}

/// A native commit value matching Jujutsu's current backend model.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Commit {
    /// Parent commit IDs.
    pub parents: Vec<CommitId>,
    /// Predecessor commits rewritten to create this commit.
    pub predecessors: Vec<CommitId>,
    /// Root-tree merge.
    pub root_tree: Merge<TreeId>,
    /// Conflict labels corresponding exactly to `root_tree` terms.
    pub conflict_labels: Merge<String>,
    /// Stable change ID.
    pub change_id: NativeChangeId,
    /// Commit description.
    pub description: String,
    /// Author identity and time.
    pub author: Signature,
    /// Committer identity and time.
    pub committer: Signature,
    /// Optional secure signature with exact signed bytes.
    pub secure_signature: Option<SecureSignature>,
}

impl Commit {
    /// Returns the exact v1 bytes passed to a commit signer.
    ///
    /// V1 signs the portable 64-byte semantic digest of this commit with
    /// [`Commit::secure_signature`] cleared. The resulting signature stores these exact bytes in
    /// [`SecureSignature::data`], so verification does not depend on Protobuf serialization.
    #[must_use]
    pub fn signing_bytes(&self) -> [u8; ID_LENGTH] {
        let mut unsigned = self.clone();
        unsigned.secure_signature = None;
        blake2b_hash(&unsigned)
    }

    /// Validates a commit's root-tree and conflict-label relationship.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidCommit`] when conflict labels do not match Jujutsu's backend contract.
    pub fn validate(&self) -> Result<(), InvalidCommit> {
        if self.root_tree.as_resolved().is_some() {
            if self.conflict_labels.as_resolved().map(String::as_str) != Some("") {
                return Err(InvalidCommit::ResolvedTreeHasLabels);
            }
        } else if self.root_tree.terms().len() != self.conflict_labels.terms().len() {
            return Err(InvalidCommit::ConflictLabelCount {
                trees: self.root_tree.terms().len(),
                labels: self.conflict_labels.terms().len(),
            });
        }
        if let Some(signature) = &self.secure_signature {
            let signing_bytes = self.signing_bytes();
            if signature.data.as_slice() != signing_bytes.as_slice() {
                return Err(InvalidCommit::SignatureDataMismatch);
            }
        }
        Ok(())
    }
}

impl ContentHash for Commit {
    fn hash(&self, state: &mut impl Update) {
        self.parents.hash(state);
        self.predecessors.hash(state);
        self.root_tree.hash(state);
        self.conflict_labels.hash(state);
        self.change_id.hash(state);
        self.description.hash(state);
        self.author.hash(state);
        self.committer.hash(state);
        self.secure_signature.hash(state);
    }
}

/// Reports a commit that does not satisfy Jujutsu's backend invariants.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum InvalidCommit {
    /// A resolved root tree used non-empty or conflicted labels.
    ResolvedTreeHasLabels,
    /// A conflicted root tree and its labels had different term counts.
    ConflictLabelCount {
        /// Root-tree terms.
        trees: usize,
        /// Label terms.
        labels: usize,
    },
    /// Stored signature data did not match the v1 unsigned semantic digest.
    SignatureDataMismatch,
}

impl fmt::Display for InvalidCommit {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ResolvedTreeHasLabels => {
                formatter.write_str("a resolved root tree must have one empty conflict label")
            }
            Self::ConflictLabelCount { trees, labels } => write!(
                formatter,
                "root-tree and conflict-label term counts differ ({trees} trees, {labels} labels)"
            ),
            Self::SignatureDataMismatch => {
                formatter.write_str("secure signature data does not match v1 signing bytes")
            }
        }
    }
}

impl Error for InvalidCommit {}

/// A copy-history node for one logical file incarnation.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct CopyHistory {
    /// Current repository path.
    pub current_path: RepoPath,
    /// Copy-history parents.
    pub parents: Vec<CopyId>,
    /// Optional identity salt.
    pub salt: Vec<u8>,
}

impl ContentHash for CopyHistory {
    fn hash(&self, state: &mut impl Update) {
        self.current_path.hash(state);
        self.parents.hash(state);
        self.salt.hash(state);
    }
}

/// An immutable value held by a native object store.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum StoredObject {
    /// Raw file content.
    File(Vec<u8>),
    /// A UTF-8 symlink target.
    Symlink(String),
    /// A tree.
    Tree(Tree),
    /// A commit.
    Commit(Box<Commit>),
    /// A copy-history node.
    Copy(CopyHistory),
}

impl StoredObject {
    /// Computes the typed semantic identifier.
    #[must_use]
    pub fn id(&self) -> ObjectId {
        match self {
            Self::File(bytes) => {
                ObjectId::File(FileId::from_digest(raw_blake2b_hash(bytes.as_slice())))
            }
            Self::Symlink(target) => {
                ObjectId::Symlink(SymlinkId::from_digest(raw_blake2b_hash(target.as_bytes())))
            }
            Self::Tree(tree) => ObjectId::Tree(TreeId::from_digest(blake2b_hash(tree))),
            Self::Commit(commit) => {
                ObjectId::Commit(CommitId::from_digest(blake2b_hash(commit.as_ref())))
            }
            Self::Copy(copy) => ObjectId::Copy(CopyId::from_digest(blake2b_hash(copy))),
        }
    }

    /// Returns the object's type.
    #[must_use]
    pub const fn kind(&self) -> ObjectKind {
        match self {
            Self::File(_) => ObjectKind::File,
            Self::Symlink(_) => ObjectKind::Symlink,
            Self::Tree(_) => ObjectKind::Tree,
            Self::Commit(_) => ObjectKind::Commit,
            Self::Copy(_) => ObjectKind::Copy,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{
        Commit, CopyHistory, CopyId, FileId, Merge, NativeChangeId, ObjectId, ObjectKind, RepoPath,
        SecureSignature, Signature, StoredObject, Timestamp, Tree, TreeValue,
    };

    fn digest(byte: u8) -> [u8; 64] {
        [byte; 64]
    }

    #[test]
    fn v1_object_size_limits_are_format_contracts() {
        let mebibyte = 1024 * 1024;

        assert_eq!(ObjectKind::File.v1_encoded_size_limit(), None);
        assert_eq!(
            ObjectKind::Symlink.v1_encoded_size_limit(),
            Some(2 * mebibyte)
        );
        assert_eq!(ObjectKind::Tree.v1_encoded_size_limit(), Some(4 * mebibyte));
        assert_eq!(ObjectKind::Commit.v1_encoded_size_limit(), Some(mebibyte));
        assert_eq!(ObjectKind::Copy.v1_encoded_size_limit(), Some(mebibyte));
    }

    #[test]
    fn tree_construction_sorts_and_rejects_duplicates() {
        let file = TreeValue::File {
            id: FileId::from_digest(digest(1)),
            executable: true,
            copy_id: Some(CopyId::from_digest(digest(2))),
        };
        let tree = Tree::new(vec![
            ("z".to_owned(), file.clone()),
            ("a".to_owned(), file.clone()),
        ])
        .expect("entries should be valid");
        assert_eq!(tree.entries()[0].0, "a");
        assert!(Tree::new(vec![("a".to_owned(), file.clone()), ("a".to_owned(), file)]).is_err());
    }

    #[test]
    fn exact_signed_bytes_change_commit_identity() {
        let tree = Tree::default();
        let super::ObjectId::Tree(root_tree) = StoredObject::Tree(tree).id() else {
            unreachable!()
        };
        let signature = Signature {
            name: "A".to_owned(),
            email: "a@example.com".to_owned(),
            timestamp: Timestamp {
                millis_since_epoch: 1,
                tz_offset_minutes: 0,
            },
        };
        let mut commit = Commit {
            parents: vec![],
            predecessors: vec![],
            root_tree: Merge::resolved(root_tree),
            conflict_labels: Merge::resolved(String::new()),
            change_id: NativeChangeId::from_bytes_exact([4; 16]),
            description: "message".to_owned(),
            author: signature.clone(),
            committer: signature,
            secure_signature: None,
        };
        let signing_bytes = commit.signing_bytes();
        commit.secure_signature = Some(SecureSignature {
            data: signing_bytes.to_vec(),
            signature: b"sig".to_vec(),
        });
        assert!(commit.validate().is_ok());
        let first = StoredObject::Commit(Box::new(commit.clone())).id();
        commit
            .secure_signature
            .as_mut()
            .expect("signature")
            .data
            .fill(0);
        assert!(commit.validate().is_err());
        let second = StoredObject::Commit(Box::new(commit)).id();

        assert_ne!(first, second);
    }

    #[test]
    fn object_and_change_ids_have_their_contract_lengths() {
        assert_eq!(FileId::from_digest([1; 64]).as_bytes().len(), 64);
        assert_eq!(
            NativeChangeId::from_bytes_exact([2; 16]).as_bytes().len(),
            16
        );
    }

    #[test]
    fn object_ids_match_v1_cross_platform_golden_fixtures() {
        let file = StoredObject::File(b"abc".to_vec());
        let symlink = StoredObject::Symlink("abc".to_owned());
        let tree = StoredObject::Tree(Tree::default());
        let ObjectId::Tree(tree_id) = tree.id() else {
            unreachable!()
        };
        let copy = StoredObject::Copy(CopyHistory {
            current_path: RepoPath::new("a").expect("valid path"),
            parents: vec![],
            salt: vec![],
        });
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
            change_id: NativeChangeId::from_bytes_exact([4; 16]),
            description: String::new(),
            author: signature.clone(),
            committer: signature,
            secure_signature: None,
        }));

        assert_eq!(
            file.id().hex(),
            "ba80a53f981c4d0d6a2797b69f12f6e94c212f14685ac4b74b12bb6fdbffa2d17d87c5392aab792dc252d5de4533cc9518d38aa8dbf1925ab92386edd4009923"
        );
        assert_eq!(symlink.id().hex(), file.id().hex());
        assert_eq!(
            tree.id().hex(),
            "482ae5a29fbe856c7272f2071b8b0f0359ee2d89ff392b8a900643fbd0836eccd067b8bf41909e206c90d45d6e7d8b6686b93ecaee5fe1a9060d87b672101310"
        );
        assert_eq!(
            copy.id().hex(),
            "b0c1c42acbac23adfc726f288200180fd1c655fad7874c912a64c494dcdfb1d7df7bc07353c567a2f4e0a932d8e6d1f08419325ecb40ded04ef45dd19dbc2592"
        );
        assert_eq!(
            commit.id().hex(),
            "ba67a9d88a2ffdc553bf76cc90154434408132c6df960a25df57173e102e0a1b3b69398510f9579de42ce79d6a5cd9a8ecf60b306633a318cafa40900dd249ab"
        );
    }
}
