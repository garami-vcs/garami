# Ashi

Ashi is Garami's experimental jj-native knot server for the Tangled ecosystem.

Tangled calls a source-control server a **knot**. Existing knots are fundamentally Git-oriented.
Ashi investigates what a knot needs when Jujutsu is the native version-control model rather than a
client layered on top of Git.

Ukemi is the corresponding client-side jj backend. The intended repository path connects Ukemi
directly to Ashi with a native Jujutsu protocol:

```text
local Jujutsu repository <-> Ukemi <-> Ashi
```

Repository objects move directly over gRPC/HTTPS. Tangled Knot owns lifecycle and authorization,
and AT Protocol supplies the user authentication used to obtain short-lived service tokens. Neither
is an object transport.

Garami is the broader ecosystem, shared model, and supporting infrastructure. Ashi is the server.
Together, the names refer to *ashi-garami*, a family of grappling entanglements: Jujutsu is commonly
abbreviated as `jj`, grappling involves tying people into knots, and Tangled uses knots as its
repository-hosting primitive.

The crate includes:

- the Tonic `Negotiate`, `Fetch`, and `Push` data plane;
- protocol 1.1 selective, reachability-constrained fetch for bounded native source browsing;
- a loopback Axum lifecycle and operator API;
- a validated process configuration and dual-plane graceful-drain runtime;
- `ashi fsck|gc|backup|restore` operator commands over the administration socket; and
- Nix package and hardened NixOS/systemd module definitions.

Hosted repository state consists of native immutable objects plus shared bookmarks and tags. It
does not contain a Git repository or shared jj operation log.

Ashi's public data plane is the Garami gRPC protocol. Its loopback-only administration plane is for
Knot lifecycle, health, readiness, and metrics. The public protocol and repository format have no
compatibility guarantee before v1 is released.

Clients negotiate `selective-reachability-fetch` to request individual objects from the exact
closure captured by `FetchStart`. The object ID is a plan-scoped continuation, not independent
authority; Ashi intentionally exposes no arbitrary object endpoint. Clients without the capability
retain eager full-closure fetch.

## Process configuration

`ashi serve` reads these environment variables:

- `ASHI_DATA_LISTEN` defaults to `127.0.0.1:50051` and must be an explicit loopback address.
- `ASHI_ADMIN_SOCKET` defaults to `/run/ashi/admin.sock`.
- `ASHI_REPOSITORY_ROOT` defaults to `/var/lib/ashi/repositories`.
- `ASHI_KNOT_AUTHORIZATION_URL` defaults to
  `http://127.0.0.1:5444/ashi/authorize` and must use an explicit loopback IP.
  Ashi derives Knot's `/push-allowed` endpoint from the same validated private base for fresh
  commit-time RBAC checks.
- `ASHI_SERVICE_DID` is required. It is the Knot DID used as the strict service-auth JWT audience
  and is advertised to Ukemi. The corresponding DID document exposes Ashi as
  `#tangled_ashi`.
- `ASHI_MAXIMUM_OBJECT_BYTES`, `ASHI_MAXIMUM_REQUEST_BYTES`, and
  `ASHI_MAXIMUM_CONCURRENT_STREAMS` configure data-plane limits.
- `ASHI_DRAIN_TIMEOUT_SECONDS` defaults to 30 seconds.
- `ASHI_GC_GRACE_SECONDS` defaults to 24 hours.

TLS terminates at the host reverse proxy. The proxy routes gRPC over HTTP/2 to
`ASHI_DATA_LISTEN`; the data listener itself deliberately cannot bind a public interface.

Operator commands connect to the Unix socket:

```sh
ashi fsck did:plc:example
ashi gc did:plc:example
ashi backup did:plc:example /var/backups/example.garami
ashi restore /var/backups/example.garami did:plc:restored
```

The runtime hosts concrete Garami `FileRepository` instances through `FilesystemStore`. Repository
data is durable beneath `ASHI_REPOSITORY_ROOT`; the public and administration listeners share that
store.

## NixOS

The package expression is `nix/package.nix`, and the NixOS module is `nix/module.nix`. The module
creates a dedicated user, state and runtime directories, a group-readable administration socket,
loopback-only network policy, and a hardened systemd service. Add the Tangled Knot service user to
the configured `services.ashi.group` so Knot can call the lifecycle API. Set
`services.ashi.serviceDid` to the Knot DID. Do not include its `#tangled_ashi` service fragment in
the JWT audience.

## License

Ashi is licensed under either Apache-2.0 or MIT, at your option.
