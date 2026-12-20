# Change Guide

This guide describes what was built in each of the three repositories and where to find it. For the
reasons behind it, see the [design log](design-log.md).

## How the pieces fit

```mermaid
flowchart LR
    JJ["jj uke (jj-uke)"] --> U["Ukemi (garami)"]
    U --> L["Local Garami store"]
    U -->|"gRPC over HTTPS"| A["Ashi (garami)"]
    A --> S["Hosted Garami store"]
    W["Web app (tangled-core)"] -->|"Selective fetch"| A
    K["Knot (tangled-core)"] -->|"Create, delete, restore"| A
    A -->|"Who is this? May they push?"| K
```

| Repository | Branch | Based on | Contents |
| --- | --- | --- | --- |
| [garami](https://github.com/garami-vcs/garami) | `main` | New project | Ashi, Ukemi, storage, protocol |
| [jj-uke](https://github.com/garami-vcs/jj-uke) | `uke` | jj 0.43 development | The `jj uke` commands |
| [tangled-core](https://github.com/garami-vcs/tangled-core) | `garami` | Tangled, July 2026 | Knot and web integration |

To see only the changes in the forks, compare each branch with its base:

- [jj-uke changes](https://github.com/garami-vcs/jj-uke/compare/main...uke)
- [tangled-core changes](https://github.com/garami-vcs/tangled-core/compare/master...garami)

## garami

### The `garami` crate

The shared model, with no network or Tangled dependencies.

| Source | Purpose |
| --- | --- |
| `object.rs`, `identifier.rs` | Files, symlinks, trees, commits, copy histories, and typed IDs |
| `content_hash.rs`, `encoding.rs` | Semantic hashing and the on-disk encoding |
| `state.rs` | Bookmarks, tags, conflicts, and repository states |
| `storage.rs` | Filesystem store, locking, recovery, `fsck`, garbage collection, and archives |
| `memory.rs` | In-memory store for tests |
| `graph.rs`, `sync.rs` | Reachability and sans-I/O transfer state machines |
| `protocol.rs`, `proto/` | Protobuf schema and conversions |
| `semantic_vectors.rs`, `testdata/` | Cross-language hash test vectors |

### The `ashi` crate

The server. It has a public data plane and a private administration plane.

| Source | Purpose |
| --- | --- |
| `rpc.rs`, `machine.rs` | The `Negotiate`, `Fetch`, and `Push` calls and their validation |
| `filesystem.rs`, `repository.rs` | Hosted repositories, push staging, quarantine, and restore |
| `auth.rs` | Calls to Knot for identity and permissions |
| `admin.rs` | Lifecycle, health, and metrics over a Unix socket |
| `operator.rs`, `command.rs` | `ashi serve`, `fsck`, `gc`, `backup`, and `restore` |
| `runtime.rs`, `config.rs` | Startup, shutdown, and configuration |

### The `ukemi` crate

The client library, used by `jj-uke`.

| Source | Purpose |
| --- | --- |
| `backend.rs` | Implements jj's `Backend` trait on a local Garami store |
| `transport.rs` | gRPC client and TLS configuration |
| `sync.rs` | Moves objects between the network and the local store |
| `lease.rs` | Selects refs to push and the values expected on the server |
| `auth.rs`, `auth/native.rs` | Credential command, OAuth login, and service tokens |
| `remote.rs` | Remote configuration |

### Specifications and tools

- [Repository format](repository-format-v1.md) covers the files on disk and how updates are published.
- [Semantic hash](semantic-hash-v1.md) is sufficient to write an independent implementation.
- [Protocol](protocol-v1.md) covers limits, fetch modes, push, and authentication.
- [Oracle scenarios](oracle-scenarios.md) lists intended comparisons with jj's Git backend.
- [Testing](testing.md) explains how to run everything.
- `scripts/oracle-local.sh` runs a small subset of the oracle scenarios.
- `nix/` contains a package and NixOS module. They have not been built or deployed.

## jj-uke

A fork of jj that registers Ukemi as a storage backend and adds one command group. Ordinary commands
such as `log`, `describe`, and `undo` are unchanged.

| Command | Purpose |
| --- | --- |
| `jj uke init` | Create a repository with no Git storage |
| `jj uke clone` | Clone a public repository over HTTPS |
| `jj uke fetch` | Fetch objects and merge remote bookmarks and tags |
| `jj uke push` | Publish selected refs atomically |
| `jj uke remote` | Add, list, rename, remove, or update remotes and accounts |
| `jj uke auth` | Log in, log out, and show accounts |

Where to look:

- `cli/src/commands/uke.rs` contains nearly all of the new code.
- `cli/src/cli_util.rs` and `cli/src/commands/mod.rs` register the backend and commands.
- `cli/tests/test_uke_command.rs` covers offline use, configuration, and input validation.
- `Cargo.toml` pins a Garami commit, and makes Ukemi use this checkout's `jj-lib`.

Fetch writes and verifies objects before changing any refs, then records the result as a normal local
jj operation. Push sends the value it expects each ref to have. If any has moved, nothing changes and
the user must fetch first.

## tangled-core

A fork of Tangled covering its Go Knot server and its web app. Git stays the default, and repositories
without a `vcs` value are treated as Git.

### Records and identity

- `lexicons/repo/` adds the optional `vcs` field, with generated code in `api/tangled/`.
- `repoident/vcs.go` defines and validates the two kinds.
- `knotserver/db/` and `appview/db/` store the kind for each repository.

### Knot

- `knotserver/repohost/` introduces a small driver interface with Git and Ashi implementations. The
  Ashi driver creates, inspects, deletes, and restores repositories through its private socket.
- `knotserver/xrpc/create_repo.go` and `delete_repo.go` use those drivers. Deleting a native repository
  quarantines it, so that it can be restored.
- `knotserver/internal.go` adds `/ashi/authorize`, which checks a service token and push permission.
- `xrpc/serviceauth/` adds single-use token validation and requires a well-formed bearer header.
- Operations that only make sense for Git return an `UnsupportedVCS` error.

### Web app

- The new-repository form offers native Jujutsu.
- `appview/repo/native.go` and `templates/repo/native.html` show bookmarks, history, directories, and
  files.
- Git-only routes, including search, comparison, forks, and archives, are rejected cleanly.

### Reading Garami from Go

- `garamiprotos/` is a pinned copy of the protocol schema with generated bindings.
- `garami/object/` decodes and verifies objects. It runs the same test vectors as the Rust code.
- `garami/client/` performs selective fetches and keeps a cache of verified objects.
- `garami/browser/` turns those objects into history, directories, and files.

By default, the web app reads at most 256 MiB per request, waits 20 seconds, lists 50 commits, and
displays files up to 1 MiB.

### Running it

`docs/native-jj-local.md` in that repository starts Redis, Ashi, an HTTPS proxy, Knot, and the web app
together.

## Following one push

1. `jj uke push` selects bookmarks or tags and negotiates with Ashi.
2. Ukemi gets a short-lived token from the user's AT Protocol server.
3. Ashi sends the token to Knot, which checks it once and returns the user's identity.
4. Ashi asks for missing objects. Each batch may reveal further dependencies, so this repeats until
   nothing is missing.
5. Ashi verifies the complete set of objects and asks Knot again whether the user may push.
6. Under a lock, Ashi compares every ref with its expected value and publishes one new state.
7. Ukemi updates jj's record of the remote.

If the push fails before step 6, no ref has changed. Uploaded objects stay unreachable and are
eventually removed.
