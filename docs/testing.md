# Native Jujutsu Testing Runbook

This runbook exercises the local Ukemi backend, the public Ashi data plane, authenticated writes,
and Ashi maintenance operations. The network sections require a configured Knot, PDS account, and
TLS reverse proxy; the Rust workspace tests do not.

## Build Garami and jj

Use a jj checkout that contains the canonical `jj uke` integration and points its `garami` and
`ukemi` dependencies at this checkout:

```sh
export GARAMI_SOURCE=/absolute/path/to/garami
export JJ_SOURCE=/absolute/path/to/jj

cd "$GARAMI_SOURCE"
cargo build --workspace
cargo build -p ashi --bin ashi

cd "$JJ_SOURCE"
cargo build -p jj-cli --bin jj
export UKE_JJ="$JJ_SOURCE/target/debug/jj"
export ASHI_BIN="$GARAMI_SOURCE/target/debug/ashi"
```

Confirm the jj workspace resolves the intended local crates before testing:

```sh
rg '^(garami|ukemi) = ' "$JJ_SOURCE/Cargo.toml"
"$UKE_JJ" uke --help
```

## Verify offline jj behavior

Keep the smoke repository beneath the project tree so its object store and working copy are easy to
inspect:

```sh
export UKE_SMOKE_ROOT="$GARAMI_SOURCE/work/uke-smoke"
test ! -e "$UKE_SMOKE_ROOT"

"$UKE_JJ" uke init "$UKE_SMOKE_ROOT"
cd "$UKE_SMOKE_ROOT"

test ! -e .git
test "$(cat .jj/repo/store/type)" = ukemi
test ! -e .jj/repo/store/git

printf 'native\n' > hello.txt
"$UKE_JJ" status
"$UKE_JJ" describe -m "Add native smoke file"
"$UKE_JJ" new -m "Continue offline work"
"$UKE_JJ" log
"$UKE_JJ" file show -r @- hello.txt
```

These ordinary jj commands must not contact Ashi and must not create Git storage or launch a Git
process.

## Start Ashi and its prerequisites

A local Ashi process needs writable project-local state plus Knot's private authorization service:

```sh
export ASHI_RUN_ROOT="$GARAMI_SOURCE/work/ashi-run"
export ASHI_DATA_LISTEN=127.0.0.1:50051
export ASHI_ADMIN_SOCKET="$ASHI_RUN_ROOT/admin.sock"
export ASHI_REPOSITORY_ROOT="$ASHI_RUN_ROOT/repositories"
export ASHI_KNOT_AUTHORIZATION_URL=http://127.0.0.1:5444/ashi/authorize
export ASHI_SERVICE_DID=did:web:knot.example

mkdir -p "$ASHI_RUN_ROOT"
"$ASHI_BIN" serve
```

The complete environment must also provide:

- Knot's internal listener on an explicit loopback or private address. `/ashi/authorize` validates
  the one-use service-auth JWT; `/push-allowed` performs the fresh commit-time RBAC check.
- A PDS account allowed to request `sh.tangled.repo.push` service-auth tokens for
  `ASHI_SERVICE_DID`.
- An HTTPS reverse proxy that routes HTTP/2 gRPC to `ASHI_DATA_LISTEN`. Ashi deliberately rejects a
  public data-listener bind.
- A Knot repository record with `vcs = "jj"` and matching Ashi repository lifecycle state.

For a local or private CA that is not installed in the platform trust store, configure the jj
command boundary with an absolute PEM path:

```sh
export JJ_UKE_EXTRA_CA=/absolute/path/to/private-ca.pem
```

The certificate augments platform roots. Certificate-chain, hostname, and HTTPS verification stay
enabled. Unsetting the variable restores platform-root-only behavior.

For a storage-only local smoke, create the Ashi repository through its Unix-socket lifecycle API.
Production creation goes through Knot:

```sh
export REPOSITORY_DID=did:plc:example
curl --fail --unix-socket "$ASHI_ADMIN_SOCKET" \
  --header 'content-type: application/json' \
  --data "{\"repositoryId\":\"$REPOSITORY_DID\",\"defaultBookmark\":\"main\"}" \
  http://localhost/v1/repositories
```

## Verify public clone and fetch

Use a hosted repository that already has a published bookmark:

```sh
export ASHI_PUBLIC_URL=https://knot.example
export PUBLIC_REPOSITORY_DID=did:plc:published
export PUBLIC_CLONE_ROOT="$GARAMI_SOURCE/work/public-clone"
test ! -e "$PUBLIC_CLONE_ROOT"

"$UKE_JJ" uke clone \
  "$ASHI_PUBLIC_URL/$PUBLIC_REPOSITORY_DID" \
  "$PUBLIC_CLONE_ROOT"

cd "$PUBLIC_CLONE_ROOT"
"$UKE_JJ" log
"$UKE_JJ" uke fetch origin
```

Clone and fetch require no bearer token. Negotiation must bind the response to the requested
repository DID and the plain Knot service DID.

## Verify authenticated push

Authenticate an account, configure it on the native remote, and publish an explicit bookmark:

```sh
export ACCOUNT_HANDLE=alice.example
export ACCOUNT_DID=did:plc:alice

"$UKE_JJ" uke auth login "$ACCOUNT_HANDLE"
"$UKE_JJ" uke auth status "$ACCOUNT_DID"

cd "$UKE_SMOKE_ROOT"
"$UKE_JJ" uke remote add origin \
  "$ASHI_PUBLIC_URL" \
  "$REPOSITORY_DID" \
  --account "$ACCOUNT_DID"
"$UKE_JJ" bookmark set main -r @-
"$UKE_JJ" uke push --bookmark main --dry-run
"$UKE_JJ" uke push --bookmark main
```

For a repository created by `jj uke clone`, replace its account-less `origin` configuration before
pushing:

```sh
"$UKE_JJ" uke remote remove origin
"$UKE_JJ" uke remote add origin \
  "$ASHI_PUBLIC_URL" \
  "$PUBLIC_REPOSITORY_DID" \
  --account "$ACCOUNT_DID"
```

A second public clone followed by `jj uke fetch origin` proves the published closure independently.
Run `jj uke fetch` and reconcile locally before retrying a stale force-with-lease rejection.

## Verify maintenance and recovery

Operator commands use the configured administration socket:

```sh
export BACKUP_PATH="$ASHI_RUN_ROOT/example.garami"
export RESTORED_REPOSITORY_DID=did:plc:restored

"$ASHI_BIN" fsck "$REPOSITORY_DID"
"$ASHI_BIN" gc "$REPOSITORY_DID"
"$ASHI_BIN" backup "$REPOSITORY_DID" "$BACKUP_PATH"
"$ASHI_BIN" restore "$BACKUP_PATH" "$RESTORED_REPOSITORY_DID"
"$ASHI_BIN" fsck "$RESTORED_REPOSITORY_DID"
```

Restart Ashi against the same `ASHI_REPOSITORY_ROOT`, repeat `fsck`, and clone the restored
repository through the HTTPS endpoint. This checks durable state-head recovery rather than only the
in-process store.

## Automated validation and environment boundaries

Run the repository-local checks with:

```sh
cargo fmt --all --check
cargo check --workspace --all-targets --all-features
cargo test --workspace --all-targets --all-features
cargo clippy --workspace --all-targets --all-features -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --all-features --no-deps
markdownlint-cli2 README.md CONTRIBUTING.md "crates/**/*.md" "docs/**/*.md"
(cd crates/garami/testdata && shasum -a 256 -c semantic-hash-v1.json.sha256)
(cd crates/garami/proto/garami/v1 && shasum -a 256 -c repository.proto.sha256)
(cd crates/garami/proto/garami/v1 && shasum -a 256 -c repository.descriptor.pb.sha256)
nix-instantiate --parse nix/package.nix
nix-instantiate --parse nix/module.nix
```

The native OAuth callback test and Ashi listener tests require permission to bind loopback TCP or
Unix sockets. A sandbox denial is an environment omission only when the same non-socket suites pass;
record the skipped test name and operating-system error. The public clone/fetch/push sequence cannot
run without an external Knot, PDS, DNS/TLS endpoint, and a `jj uke`-enabled jj checkout. Record those
missing services explicitly instead of describing the local Rust suites as end-to-end coverage.

Some managed macOS runners also forbid invoking `sandbox-exec`. In that case, run the local oracle
with `GARAMI_ORACLE_DISABLE_NETWORK_SANDBOX=1`; its exit-97 Git shim still proves that native
commands launch no Git process, but network denial remains an explicit omission.
