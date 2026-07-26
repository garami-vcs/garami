# Garami

Garami provides the shared domain model for an experimental ecosystem for native Jujutsu repository
hosting and collaboration.

The crate defines validated, owned identifiers for repositories, changes, and operations. It also
provides `RepositoryRef`, which identifies a repository at a specific point in its Jujutsu
operation history without treating a Git commit as the canonical repository state.

```rust
use garami::{OperationId, RepositoryId, RepositoryRef};

let repository = RepositoryId::new("garami")?;
let operation = OperationId::new("operation-42")?;
let reference = RepositoryRef::new(repository, operation);

assert_eq!(reference.repository_id().as_str(), "garami");
# Ok::<(), garami::InvalidIdentifier>(())
```

Garami is also the name of the broader ecosystem:

- Ashi is the jj-native knot server.
- Ukemi is the client-side backend that will communicate directly with Ashi.

The project is exploratory and has no stable API, protocol, storage model, or compatibility
guarantee.

## License

Garami is licensed under either Apache-2.0 or MIT, at your option.
