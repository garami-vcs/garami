//! Server-facing repository abstractions for Ashi.
//!
//! Ashi is the first Garami component. This crate currently defines synchronous discovery and
//! description operations plus an in-memory implementation. It does not define a network protocol,
//! persistence format, or stable API.
//!
//! The intended repository client is Ukemi, which will communicate directly with Ashi through a
//! jj-native protocol. Tangled and `ATProto` are not intermediaries in that repository transport.
//!
//! ```
//! use ashi::{
//!     DescribeRepositoryRequest, HostedRepository, InMemoryRepositoryService, RepositoryService,
//! };
//! use garami::{ChangeId, OperationId, RepositoryId, RepositoryRef};
//!
//! let id = RepositoryId::new("garami")?;
//! let reference = RepositoryRef::new(id.clone(), OperationId::new("op-1")?);
//! let repository =
//!     HostedRepository::new(reference, "Garami").with_head_changes([ChangeId::new("change-1")?]);
//! let service = InMemoryRepositoryService::from_repositories([repository]);
//!
//! let response = service.describe(DescribeRepositoryRequest::new(id))?;
//! assert_eq!(response.repository().name(), "Garami");
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```

mod memory;
mod model;
mod service;

#[doc(inline)]
pub use memory::InMemoryRepositoryService;
#[doc(inline)]
pub use model::{
    DescribeRepositoryRequest, DescribeRepositoryResponse, DiscoverRepositoriesRequest,
    DiscoverRepositoriesResponse, HostedRepository, RepositorySummary,
};
#[doc(inline)]
pub use service::{RepositoryService, RepositoryServiceError};
