# Git-Backend Oracle Scenarios

## Purpose

The current jj implementation is the behavioral specification for backend-visible semantics.
These scenarios execute the same user actions in an isolated Git-backed jj repository and an
isolated Ukemi-backed repository, then compare normalized results. They do not require identical
object IDs or operation IDs.

## Normalized observations

Each scenario records:

- the commit graph using stable scenario labels instead of backend commit IDs;
- change IDs and predecessor relationships;
- parent lists and root-tree merge arity;
- file content, executable bits, symlinks, and opaque submodule IDs;
- conflict labels and materialized conflict behavior;
- author, committer, timestamps, descriptions, and exact signed bytes;
- copy IDs, histories, and copy records;
- local bookmarks, tags, remote-tracking refs, and resolved/conflicted targets; and
- command exit class plus machine-readable diagnostics.

Operation IDs, backend object IDs, filesystem timestamps, progress output, and incidental path
spelling are normalized away.

## Local scenarios

The required local matrix covers:

1. empty initialization and root/empty-tree invariants;
2. file creation, modification, deletion, and a file of at least 1 GiB;
3. executable-bit and symlink transitions;
4. directories, sorted entries, and non-UTF-8 rejection boundaries;
5. linear commits, merges, octopus parents, and predecessor IDs;
6. divergent root-tree conflicts and conflict labels;
7. author/committer timestamps and signed commits;
8. copy, rename, replacement, copy merges, and related-copy traversal;
9. rebase, squash, split, duplicate, abandon, restore, and resolve;
10. undo/redo, multiple workspaces, and concurrent ordinary commands; and
11. opaque Git-submodule values supplied through the backend test API.

Every local scenario runs with DNS and socket creation disabled for the Ukemi-backed repository.

## Remote scenarios

The remote matrix covers:

1. public clone and incremental fetch;
2. selected bookmark and tag fetch;
3. three-way merge of local and remote ref observations;
4. push by bookmark, tag, revision, change, named selection, tracked refs, and deletion;
5. dry-run with no object or ref publication;
6. atomic multi-ref push and stale force-with-lease rejection;
7. disconnect and retry before, during, and after each protocol message;
8. duplicate request IDs with equal and unequal payloads;
9. missing, corrupt, oversized, and wrong-kind objects;
10. unreachable-object confinement after an abandoned upload;
11. incompatible protocol and object-format majors; and
12. cancellation, deadlines, object limits, request limits, and concurrency limits.

## Storage and control-plane scenarios

Storage tests terminate a writer around every temporary write, synchronization, rename, lock, state
write, head addition, and old-head removal. Reopening must yield the complete old state or complete
new state. A recoverable parent-plus-child head pair chooses the child; unrelated heads fail closed.

Two to eight processes race identical object writes, disjoint and conflicting pushes, fetches,
garbage collection, and backups. A restored backup must pass `fsck` and clone to the same normalized
graph and refs.

Tangled scenarios cover legacy records without `vcs`, unchanged Git lifecycle behavior, native
create/delete compensation, quarantine restore, public reads, owner and collaborator pushes,
revoked access, bad token audience or method, expiry and replay, and typed rejection from Git-only
features.
