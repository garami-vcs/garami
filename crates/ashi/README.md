# Ashi

Ashi is Garami's experimental jj-native knot server for the Tangled ecosystem.

Tangled calls a source-control server a **knot**. Existing knots are fundamentally Git-oriented.
Ashi investigates what a knot needs when Jujutsu is the native version-control model rather than a
client layered on top of Git.

Garami is the broader ecosystem, shared model, and supporting infrastructure. Ashi is the server.
Together, the names refer to *ashi-garami*, a family of grappling entanglements: Jujutsu is commonly
abbreviated as `jj`, grappling involves tying people into knots, and Tangled uses knots as its
repository-hosting primitive.

The crate currently includes:

- request and response types for repository discovery and description;
- a synchronous `RepositoryService` trait; and
- an `InMemoryRepositoryService` for tests and early domain experiments.

Repository descriptions refer to a Jujutsu operation and can advertise head change identities.
They do not assume that a Git commit is the canonical repository state.

```rust
use ashi::{
    DescribeRepositoryRequest, HostedRepository, InMemoryRepositoryService, RepositoryService,
};
use garami::{OperationId, RepositoryId, RepositoryRef};

let id = RepositoryId::new("garami")?;
let reference = RepositoryRef::new(id.clone(), OperationId::new("op-1")?);
let service =
    InMemoryRepositoryService::from_repositories([HostedRepository::new(reference, "Garami")]);

let response = service.describe(DescribeRepositoryRequest::new(id))?;
assert_eq!(response.repository().name(), "Garami");
# Ok::<(), Box<dyn std::error::Error>>(())
```

Ashi is exploratory and has no stable API, protocol, storage model, or compatibility guarantee. It
does not currently provide networking, persistence, authentication, ATProto integration, or direct
jj integration. Its immediate purpose is to identify what a jj-native knot needs to store,
exchange, and expose.

## License

Ashi is licensed under either Apache-2.0 or MIT, at your option.
