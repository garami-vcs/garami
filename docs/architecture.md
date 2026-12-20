# Native Jujutsu Hosting Architecture

## Product boundary

Garami, Ukemi, and Ashi form a native Jujutsu hosting stack:

```mermaid
flowchart LR
    JJ["Stock jj CLI"] --> U["Ukemi backend and client"]
    U --> L["Local Garami repository"]
    U -->|"gRPC over HTTPS"| A["Ashi"]
    A --> H["Hosted Garami repository"]
    K["Tangled Knot"] -->|"Lifecycle and authorization"| A
    U -->|"OAuth and service auth"| P["User PDS"]
```

Garami owns the stable shared data contracts. Ukemi adapts those contracts to jj and implements the
`jj uke` user workflows. Ashi serves the public repository protocol and a separate loopback
administration API. Tangled Knot remains the product control plane and source of current
authorization policy.

No native repository contains a `.git` directory or invokes a Git process.

## Shared and local state

The shared repository contains:

- immutable file, symlink, tree, commit, and copy-history objects;
- typed semantic object IDs;
- a default bookmark;
- shared bookmarks and tags; and
- immutable repository-state transactions.

The following jj data remains local:

- operation and view stores;
- operation heads and undo/redo history;
- workspace state;
- remote-tracking state;
- indexes and derived caches; and
- working-copy state.

This boundary is what makes offline work unsurprising. Once a repository is cloned or fetched,
commit, diff, log, rebase, resolve, undo, workspace, and working-copy operations do not consult a
remote or refresh credentials.

## Process and trust boundaries

The v1 server is a single Linux/NixOS node. Ashi may serve many repositories, but each repository
uses local filesystem semantics and an independent ref-publication lock.

Public clients may negotiate and fetch published refs. Push requires a short-lived AT Protocol
service-auth token. Ashi forwards the bearer token to Knot's loopback authorization endpoint and
uses only the actor DID returned by Knot. A client-supplied actor name or DID is never trusted.

TLS terminates at the host reverse proxy. It routes gRPC traffic to Ashi and normal Tangled traffic
to Knot. The Ashi administration listener and Knot authorization endpoint are loopback or
Unix-socket only. Push authentication consumes the one-use service token at the start of the RPC,
then Ashi performs a fresh Knot `/push-allowed` RBAC check while committing the ref transaction.

## Runtime design

Garami's synchronization engines are sans-I/O state machines. They accept validated messages and
repository observations, then return explicit actions. Ukemi and Ashi adapt those actions to Tonic,
Tokio, credentials, and filesystem I/O.

The public data plane consists of exactly three RPCs:

- `Negotiate`
- `Fetch`
- `Push`

The separate administration plane owns health, readiness, metrics, repository creation and
inspection, default-bookmark changes, quarantine deletion, and restore.

## V1 scope

V1 is a production single-node release with public reads and authenticated writes. It includes
native local storage, stock-jj integration, recovery tools, backups, Knot lifecycle integration,
and NixOS/systemd packaging.

Published bookmarks, history, directories, and files can be browsed through Tangled using selective
fetch.

V1 deliberately excludes private repositories, SSH, Git conversion, pull requests, search, CI,
mirroring, federation, cloud object stores, network filesystems, and distributed or highly available
Ashi.
