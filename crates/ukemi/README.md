# Ukemi

Ukemi is Garami's client-side backend for connecting a local Jujutsu repository directly to an
Ashi server.

The name comes from the practice of receiving a technique safely and adapting to it. That fits the
backend's role in receiving, translating, and reconciling remote repository state for jj.

The intended repository path is direct:

```text
local Jujutsu repository <-> Ukemi <-> Ashi
```

Ukemi and Ashi use a native Jujutsu protocol in place of the Git backend and transport conversation.
Repository objects move over gRPC/HTTPS. AT Protocol supplies login and service authorization but
is not the object transport.

The crate adapts Garami's objects to jj's backend interface. Hosting workflows are built into the
normal jj binary under `jj uke`; ordinary jj commands use only the local Garami store. Jujutsu
operations, views, workspaces, remote tracking, and indexes remain in jj's existing local stores
and never cross the wire.

```rust
use ukemi::{Remote, RemoteEndpoint, RemoteName, RepositoryId};

let remote = Remote::new(
    RemoteName::new("origin")?,
    RemoteEndpoint::new("https://knot.example")?,
    RepositoryId::new("did:plc:repository")?,
);

assert_eq!(remote.repository().as_str(), "did:plc:repository");
# Ok::<(), Box<dyn std::error::Error>>(())
```

## Current integration boundary

With the `jj` feature, Ukemi provides a registered `Backend` named `ukemi`. The implementation
stores files, symlinks, trees, commits, and copy histories in Garami's sharded filesystem
repository. The backend exposes deterministic persisted root objects, performs index-rooted
reachability garbage collection, and keeps Jujutsu's operation, operation-heads, workspace, and
index stores local. No Git repository or Git process participates.

Git submodule identifiers remain opaque values, matching Jujutsu's backend contract. Copy-history
relationships are available through Garami's derived copy index. Ukemi answers Jujutsu's
copy-record queries lazily in reverse-topological order and rejects ambiguous ancestry instead of
inventing a source. The high-level synchronization adapter streams fetched objects through bounded
temporary files into the local backend and exposes requested local object files to push without
buffering whole objects in memory.

The canonical jj integration registers this backend and implements `jj uke init`, public
clone/fetch, native remote management, authenticated atomic push, and remote-reference
reconciliation. The jj command layer lives in the jj source tree; this crate owns the reusable
backend, authentication, transport, and synchronization pieces. Building the complete command
surface therefore requires both source trees. See the
[native testing runbook](../../docs/testing.md) for the exact build and integration boundary.

The `native-auth` feature uses `atrium-oauth` 0.1.7 for PAR, PKCE, DPoP, callback-state validation,
session refresh, and service-auth requests. `jj uke auth login` listens on a random IPv4 loopback
port and stores the OAuth session and DPoP private key in the OS credential store. Repository
configuration may select an account DID but never contains session secrets.

Native secure persistence currently supports macOS Keychain and Windows Credential Manager. Builds
for other targets fail the native authentication command explicitly. Headless automation can set
`JJ_UKE_CREDENTIAL_COMMAND` to opt into the external JSON credential protocol; configuring that
variable deliberately overrides native authentication rather than acting as a silent fallback.
The headless service-auth request is bound to the negotiated Knot audience and push method.

HTTPS clients trust the platform root store. A jj command may additionally load one PEM CA file
from `JJ_UKE_EXTRA_CA` and pass its bytes to `AshiClient::connect_with_extra_ca`; the additional CA
augments platform roots and does not disable certificate or hostname verification.

For pushes, Ukemi requests `com.atproto.server.getServiceAuth` with the Knot DID as `aud` and
`sh.tangled.repo.push` as `lxm`. The AT Protocol procedure accepts a DID rather than a DID URL;
`#tangled_ashi` identifies the service endpoint in the Knot DID document and is therefore not
appended to the JWT audience.

Ukemi's public API and the v1 protocol have no compatibility guarantee before v1 is released.

## License

Ukemi is licensed under either Apache-2.0 or MIT, at your option.
