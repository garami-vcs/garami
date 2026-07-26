//! Native Jujutsu repository hosting for Tangled Knot.
//!
//! Ashi exposes Garami repositories through exactly three public Tonic RPCs: negotiate, fetch, and
//! push. Reads are public and limited to object closures selected by published ref names. Pushes
//! delegate their bearer token to Knot and use only the actor DID returned by Knot.
//!
//! The [`machine`] module owns deterministic framing and stream-order validation. Repository
//! storage and authorization remain explicit effects behind [`RepositoryData`] and
//! [`PushAuthorizer`]. Knot manages lifecycle through the separate loopback [`admin`] API.

/// Loopback lifecycle and operator administration.
pub mod admin;
/// Push authorization delegated to Tangled Knot.
pub mod auth;
/// Process and operator command parsing.
pub mod command;
/// Validated process configuration.
pub mod config;
/// Concrete filesystem repository host.
pub mod filesystem;
/// Sans-I/O fetch framing and push validation.
pub mod machine;
/// Local operator client.
pub mod operator;
/// Repository effects required by the Ashi adapters.
pub mod repository;
/// Tonic implementation of the public data plane.
pub mod rpc;
/// Dual-plane process runtime and graceful shutdown.
pub mod runtime;

#[cfg(unix)]
#[doc(inline)]
pub use admin::serve_admin_socket;
#[doc(inline)]
pub use admin::{
    AdminError, MaintenanceReport, RepositoryAdmin, RepositoryDescription, RepositoryMaintenance,
    admin_router, operator_router,
};
#[doc(inline)]
pub use auth::{AuthorizationError, KnotAuthorizer, PushAuthorizer};
#[doc(inline)]
pub use command::{Command, CommandError, help_text, run_operator};
#[doc(inline)]
pub use config::{ConfigError, ServerConfig};
#[doc(inline)]
pub use filesystem::FilesystemStore;
#[doc(inline)]
pub use machine::{OBJECT_CHUNK_BYTES, PushAction, PushMachine, StreamError, encode_fetch_object};
#[doc(inline)]
pub use operator::{OperatorClient, OperatorError};
#[doc(inline)]
pub use repository::{
    FetchPlan, OBJECT_VERSION, ObjectSlice, PROTOCOL_VERSION, ProtocolVersion, PushPreparation,
    PushProposal, PushResult, RefSelector, RepositoryAdvertisement, RepositoryData,
    RepositoryError, RepositoryLimits, StoredObject,
};
#[doc(inline)]
pub use rpc::AshiService;
#[doc(inline)]
pub use runtime::{AshiStore, RuntimeError, serve, shutdown_signal};
