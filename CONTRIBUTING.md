# Contributing to Garami

Garami is an early experiment. Before proposing a broad protocol or storage design, open a focused
discussion that states the jj concepts being preserved and the assumptions being tested.

## Development setup

Install stable Rust with the `rustfmt` and `clippy` components. The checked-in toolchain file
configures these automatically when using rustup.

Run the full local validation suite before submitting a change:

```sh
cargo fmt --all --check
cargo check --workspace --all-targets
cargo test --workspace --all-targets
cargo clippy --workspace --all-targets -- -D warnings
```

Keep changes focused, document public APIs with Rustdoc, and include tests for observable behavior.
Avoid adding server frameworks, storage systems, or protocol dependencies until an experiment
demonstrates why they are needed.

## Packaging

Inspect both package archives before attempting a release:

```sh
cargo package -p garami --list
cargo package -p ashi --list
cargo package -p ukemi --list
cargo publish -p garami --dry-run
cargo publish -p ashi --dry-run
cargo publish -p ukemi --dry-run
```

Publishing requires maintainer approval. Never run `cargo publish` as part of ordinary validation.
