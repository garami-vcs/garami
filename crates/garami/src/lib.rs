//! Shared contracts for native Jujutsu hosting.
//!
//! Garami owns the durable object and shared-reference formats used by Ashi and Ukemi. Jujutsu
//! operation, view, workspace, and index state remains local to a client and is deliberately
//! absent from this protocol.
//!
//! ```
//! use garami::{OperationId, RepositoryId, RepositoryRef};
//!
//! let repository = RepositoryId::new("garami")?;
//! let operation = OperationId::new("operation-42")?;
//! let reference = RepositoryRef::new(repository, operation);
//!
//! assert_eq!(reference.repository_id().as_str(), "garami");
//! # Ok::<(), garami::InvalidIdentifier>(())
//! ```

pub mod content_hash;
mod encoding;
mod graph;
mod identifier;
pub mod memory;
pub mod object;
pub mod protocol;
mod repository;
pub mod state;
pub mod storage;
pub mod sync;

#[cfg(test)]
mod semantic_vectors;

#[doc(inline)]
pub use identifier::{ChangeId, InvalidIdentifier, OperationId, RepositoryId};
#[doc(inline)]
pub use memory::InMemoryRepository;
#[doc(inline)]
pub use object::{
    Commit, CommitId, CopyHistory, CopyId, FileId, InvalidChangeId, Merge, NativeChangeId,
    ObjectId, ObjectKind, RepoPath, SecureSignature, Signature, StoredObject, SymlinkId, Timestamp,
    Tree, TreeId, TreeValue,
};
#[doc(inline)]
pub use repository::RepositoryRef;
#[doc(inline)]
pub use state::{
    InvalidRefName, InvalidRefTarget, RefKind, RefName, RefTarget, RefUpdate, RepositoryState,
    StateId, TransactionError, TransactionRequest, TransactionResult,
};
#[doc(inline)]
pub use storage::{ArchiveReport, FileRepository, FsckIssue, FsckReport, GcReport, StorageError};
