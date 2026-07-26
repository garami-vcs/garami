# Repository Guidelines

## Project Structure and Module Organization

Garami is a Rust 2024 workspace with three publishable crates:

- `crates/ashi/` contains the server-facing `ashi` crate. Its `model.rs`, `service.rs`, and
  `memory.rs` files define repository requests, the service boundary, and the in-memory
  implementation.
- `crates/garami/` contains the shared domain model. `identifier.rs` owns validated Jujutsu
  identifiers; `repository.rs` owns repository references.
- `crates/ukemi/` contains the client-side backend that will connect local jj repositories directly
  to Ashi. Keep its model independent of Tangled and ATProto transport.
- `.github/workflows/ci.yml` defines the required formatting, check, test, and Clippy jobs.

The root `Cargo.toml` is a virtual workspace manifest and does not define a package.

Unit tests stay beside their owning modules in `#[cfg(test)]` blocks. Public usage examples belong
in Rustdoc and must compile as doctests.

## Build, Test, and Development Commands

Run these commands from the workspace root:

```sh
cargo fmt --all --check
cargo check --workspace --all-targets
cargo test --workspace --all-targets
cargo clippy --workspace --all-targets -- -D warnings
```

Use `cargo +nightly fmt --all` when applying the unstable preferences in `rustfmt.toml`, including
comment formatting, import grouping, and Rustdoc code formatting.

## Coding Style and Naming Conventions

Let Rustfmt determine layout and use four-space indentation. Name modules and functions in
`snake_case`, types and traits in `UpperCamelCase`, and constants in `SCREAMING_SNAKE_CASE`.
Prefer validated domain types over loose strings, direct control flow over elaborate abstractions,
and minimal dependencies. Keep public APIs documented and exploratory claims explicit. Unsafe code
is forbidden; missing public documentation and Clippy pedantic findings are warnings.

## Testing Guidelines

Write behavior-oriented test names such as `unknown_repository_returns_requested_identity`.
Exercise public contracts, validation failures, and jj-native state distinctions rather than
implementation trivia. There is no numeric coverage target; every observable behavior change
should carry proportionate unit or doctest evidence.

## Change and Pull Request Guidelines

Use jj for local version control. Start separate work with `jj new`, describe it early, and keep one
coherent purpose per change. History uses short imperative summaries such as `Explain the Garami
and Ashi naming`; do not add Conventional Commit prefixes.

Pull requests should explain purpose, API or compatibility effects, validation run, and deferred
work. Link relevant issues, but do not create placeholder issues or include screenshots for
non-visual changes.

## Release Safety

Inspect package contents and run every publish dry-run before release. Publishing requires explicit
maintainer approval. Publish `garami` before `ashi` and `ukemi`, because both component crates
resolve Garami through crates.io.
