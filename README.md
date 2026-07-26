# Garami

Garami is an experimental ecosystem for native Jujutsu repository hosting and
collaboration.

**Ashi** is the first component: an initial jj-native repository server experiment. The names come
from *ashi-garami*, a family of grappling entanglements. Garami names the ecosystem and shared
library; Ashi names the server.

This project is exploratory. It has no stable protocol or API, and the current crates establish a
small vocabulary for further experiments rather than a finished hosting design.

## Why jj-native hosting?

A jj-native host may preserve collaboration concepts that a Git forge does not model directly:

- operation history, including how repository state evolved;
- change identity that remains meaningful as commits are rewritten;
- mutable commits as an ordinary part of a workflow;
- conflicts represented as first-class repository state; and
- collaboration designed around jj concepts rather than translated through Git branches.

These are investigation areas, not compatibility or protocol claims. Garami does not yet implement
networking, persistence, ATProto integration, or direct integration with jj.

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
