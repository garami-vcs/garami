# Ukemi

Ukemi is Garami's client-side backend for connecting a local Jujutsu repository directly to an
Ashi server.

The name comes from the practice of receiving a technique safely and adapting to it. That fits the
backend's role in receiving, translating, and reconciling remote repository state for jj.

The intended repository path is direct:

```text
local Jujutsu repository <-> Ukemi <-> Ashi
```

Ukemi and Ashi will use a native Jujutsu protocol in place of the Git transport conversation that
normally connects Git to a Tangled knot. This path does not go through Tangled or ATProto, and
ATProto is not the Ashi repository transport protocol. Tangled remains the hosting and product
ecosystem that inspires the knot server model.

The future protocol should treat changes, operations, rewritten history, and conflicts as
first-class data. The crate does not implement networking or reconciliation yet. It currently
provides a small client-side value for recording repository state observed from Ashi without
prescribing a wire format.

```rust
use garami::{OperationId, RepositoryId, RepositoryRef};
use ukemi::RemoteRepositoryState;

let reference = RepositoryRef::new(
    RepositoryId::new("garami")?,
    OperationId::new("operation-42")?,
);
let state = RemoteRepositoryState::new(reference);

assert_eq!(state.reference().repository_id().as_str(), "garami");
# Ok::<(), garami::InvalidIdentifier>(())
```

Ukemi is exploratory and has no stable API, protocol, transport, or compatibility guarantee.

## License

Ukemi is licensed under either Apache-2.0 or MIT, at your option.
