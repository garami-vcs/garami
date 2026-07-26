//! Shared domain types for the Garami ecosystem.
//!
//! Garami models Jujutsu repositories in terms of repository, change, and operation identities.
//! The types in this crate are deliberately small: they validate safe opaque identifiers without
//! prescribing an object format or collaboration protocol.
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

mod identifier;
mod repository;

#[doc(inline)]
pub use identifier::{ChangeId, InvalidIdentifier, OperationId, RepositoryId};
#[doc(inline)]
pub use repository::RepositoryRef;
