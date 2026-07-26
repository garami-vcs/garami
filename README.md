# Garami

Garami is an experimental ecosystem for native Jujutsu repository hosting and
collaboration.

## Garami and Ashi

Garami explores bringing native Jujutsu repository hosting to the Tangled ecosystem.

Tangled calls a source-control server a **knot**. Today, a knot is fundamentally Git-oriented.
Garami explores what a knot could look like if Jujutsu were the native version-control model rather
than a client layered on top of Git.

The project uses two related names:

- **Garami** is the broader ecosystem, shared model, and supporting infrastructure.
- **Ashi** is the jj-native knot server.

Together, the names refer to *ashi-garami*, a family of grappling entanglements. The reference is
deliberately playful: Jujutsu is commonly abbreviated as `jj`, grappling involves tying people into
knots, and Tangled uses knots as its repository-hosting primitive.

The goal is to investigate a genuinely jj-native Tangled knot, rather than another Git server that
happens to accept `jj` clients. That may eventually mean treating Jujutsu concepts as first-class
server-side data:

- stable change identities rather than commit hashes alone;
- operation history and repository evolution;
- mutable commits and rewritten history;
- conflicts represented as committed state;
- bookmarks, workspaces, and jj-native collaboration workflows; and
- interoperability with Tangled and ATProto without forcing Git to remain the canonical
  abstraction.

Ashi is still exploratory. There is no stable protocol, storage model, API, or compatibility
guarantee. Its immediate purpose is to identify what a jj-native knot needs to store, exchange, and
expose, and where that differs from the assumptions of a conventional Git forge. Garami does not
yet implement networking, persistence, ATProto integration, or direct integration with jj.

## Current status

The workspace contains two publishable Rust libraries at version `0.0.1`:

- `garami` provides validated repository, change, and operation identifiers plus repository
  references.
- `ashi` provides repository discovery and description types, a service trait, and an in-memory
  implementation for tests and domain experiments.

## Workspace layout

```text
.
├── src/                 # garami shared domain model
└── crates/
    └── ashi/            # ashi server-facing abstractions
```

## Development

The workspace uses stable Rust and requires Rust 1.85 or newer.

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
