# Garami

Garami is an experimental ecosystem for native Jujutsu repository hosting and
collaboration.

> [!WARNING]
> This is an unmaintained experiment, written largely with AI assistance. It worked end to end on a
> local development machine in July 2026, but it has not been deployed or independently reviewed
> for security. Treat it as a source of ideas rather than something to run in production.

## Repositories

The experiment spans three repositories:

- [garami](https://github.com/garami-vcs/garami) (this one) contains the Ashi server, the Ukemi
  client library, the protocol, and the storage format.
- [jj-uke](https://github.com/garami-vcs/jj-uke) is a Jujutsu fork that adds the `jj uke` commands.
- [tangled-core](https://github.com/garami-vcs/tangled-core) is a Tangled fork whose Go knot
  server and web app create, authorize, and browse repositories hosted by Ashi.

## Garami, Ashi, and Ukemi

Garami explores bringing native Jujutsu repository hosting to the Tangled ecosystem.

Tangled calls a source-control server a **knot**. Today, a knot is fundamentally Git-oriented.
Garami explores what a knot could look like if Jujutsu were the native version-control model rather
than a client layered on top of Git.

The project uses three related names:

- **Garami** is the broader ecosystem, shared model, and supporting infrastructure.
- **Ashi** is the jj-native knot server.
- **Ukemi** is the client-side jj backend that connects a local repository to Ashi.

Garami and Ashi refer to *ashi-garami*, a family of grappling entanglements. The reference is
deliberately playful: Jujutsu is commonly abbreviated as `jj`, grappling involves tying people into
knots, and Tangled uses knots as its repository-hosting primitive. *Ukemi* is the practice of
receiving a technique safely and adapting to it, matching the backend's role in receiving,
translating, and reconciling remote repository state for jj.

## Architecture

The repository data path connects Ukemi directly to Ashi:

```text
jj <-> Ukemi <-> local Garami store <-> Ashi <-> hosted Garami store
```

This native protocol replaces the Git backend and Git transport. It uses gRPC over HTTPS; AT
Protocol supplies user authentication and short-lived service authorization, but it is not the
repository transport. Tangled Knot owns repository lifecycle and authorization policy.

Garami stores and exchanges the data required by jj's commit backend:

- files, symlinks, trees, commits, copy histories, and typed semantic object IDs;
- change IDs, root-tree merges, conflict labels, signatures, and predecessor IDs; and
- shared bookmarks, tags, and atomic ref transactions.

Jujutsu operation history, views, workspaces, remote tracking, and indexes stay in jj's existing
local stores. Ordinary commands therefore remain completely offline. Only `jj uke clone`,
`jj uke fetch`, `jj uke push`, and `jj uke auth login` require a network.

To build something similar, start with [reimplementing Garami](docs/reimplementing.md).
The [design log](docs/design-log.md) explains how the design came about, and the
[change guide](docs/change-guide.md) describes what was changed in each repository.

See the v1 [architecture](docs/architecture.md), [repository format](docs/repository-format-v1.md),
[semantic hash](docs/semantic-hash-v1.md), [protocol](docs/protocol-v1.md),
[testing runbook](docs/testing.md), and [oracle scenarios](docs/oracle-scenarios.md).

## Current status

The workspace contains three Rust crates:

- `garami` owns the shared object model, semantic hashing, repository format, and protocol.
- `ashi` hosts Garami repositories and exposes the public data plane and loopback admin plane.
- `ukemi` adapts Garami to jj and exposes hosting workflows under `jj uke`.

The v1 protocol and storage formats are experimental and carry no compatibility guarantee.

## Workspace layout

```text
.
└── crates/
    ├── ashi/            # ashi server-facing abstractions
    ├── garami/          # garami shared domain model
    └── ukemi/           # ukemi client-side backend abstractions
```

## Development

The workspace uses stable Rust and requires Rust 1.85 or newer. Building also requires `protoc`, the
Protocol Buffers compiler.

```sh
cargo fmt --all --check
cargo check --workspace --all-targets
cargo test --workspace --all-targets
cargo clippy --workspace --all-targets -- -D warnings
```

See [CONTRIBUTING.md](CONTRIBUTING.md) for the complete local validation and packaging commands.

## License

Garami is licensed under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE)); or
- MIT License ([LICENSE-MIT](LICENSE-MIT))

at your option.
