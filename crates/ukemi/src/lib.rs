//! Native Jujutsu client support for Garami repositories.
//!
//! Ukemi owns the local backend adapter, remote definitions, Ashi transport,
//! and native AT Protocol authentication used by the built-in `jj uke`
//! command. An explicit credential-command override supports headless
//! automation.
//! Ordinary Jujutsu commands operate only on the local backend. They do not
//! contact an Ashi server or read authentication credentials.

/// Credential-helper requests and responses.
pub mod auth;
#[cfg(feature = "jj")]
/// The local native Jujutsu backend adapter.
pub mod backend;
/// Backend-neutral publication selection and force-with-lease checks.
pub mod lease;
/// Validated native remote configuration.
pub mod remote;
#[cfg(feature = "jj")]
/// High-level object transfer between Ashi and a local Ukemi backend.
pub mod sync;
/// The HTTPS/Tonic Ashi client.
pub mod transport;

#[cfg(feature = "jj")]
#[doc(inline)]
pub use backend::{UkemiBackend, store_factories};
#[doc(inline)]
pub use garami::RepositoryId;
#[doc(inline)]
pub use remote::{InvalidRemote, Remote, RemoteEndpoint, RemoteName};
#[cfg(feature = "jj")]
#[doc(inline)]
pub use sync::{fetch_into_backend, push_from_backend};
