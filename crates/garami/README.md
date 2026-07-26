# Garami

Garami provides the shared domain model, repository format, and synchronization contracts for
native Jujutsu repository hosting.

Garami stores immutable files, symlinks, trees, commits, and copy histories under typed semantic
IDs. Shared bookmarks and tags advance through atomic repository-state transactions. Jujutsu
operations, views, workspaces, and indexes remain local and are not part of Garami's wire format.

The crate provides an in-memory protocol harness and a concrete multi-process filesystem
repository. The filesystem format uses sharded immutable objects, atomic create-if-absent
publication, synchronized state snapshots, ref leases, idempotent transactions, bounded-memory
reachability checks, `fsck`, young-object-grace garbage collection, and streaming backup archives.
Fetch and push state machines are sans-I/O and independent of the Tonic transport adapter.
Protocol 1.1 adds negotiated selective fetch within a pinned reachable plan while preserving eager
full-closure behavior for existing clients and object format 1.0.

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

The format is explicitly versioned but has no compatibility guarantee before v1 is released.
`FileRepository` requires reliable file locking, hard-link creation, directory synchronization, and
same-filesystem temporary storage. Network filesystems are outside the v1 support contract. Garami
does not expose a stable database-provider abstraction.

The language-neutral [semantic hash specification](../../docs/semantic-hash-v1.md) and pinned
[Protobuf generation contract](proto/README.md) define the cross-language verification boundary.

## License

Garami is licensed under either Apache-2.0 or MIT, at your option.
