# Ashi

Ashi provides the initial server-facing abstractions for Garami, an experimental ecosystem for
native Jujutsu repository hosting and collaboration.

The name comes from *ashi-garami*, a family of grappling entanglements. Garami is the ecosystem and
shared domain crate; Ashi is the repository server experiment.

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

Ashi is exploratory and has no stable API or protocol. It does not currently provide networking,
persistence, authentication, ATProto integration, or direct jj integration.

## License

Ashi is licensed under either Apache-2.0 or MIT, at your option.
