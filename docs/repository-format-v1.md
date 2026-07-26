# Garami Repository Format V1

## Filesystem contract

The repository must reside on one local filesystem with reliable advisory file locks, atomic
same-filesystem rename, and file and directory synchronization. Network filesystems are not
supported in v1.

The normative layout is:

```text
repository/
├── format
├── objects/
│   ├── files/
│   ├── symlinks/
│   ├── trees/
│   ├── commits/
│   └── copies/
├── states/
├── heads/
├── locks/
│   └── refs.lock
├── tmp/
└── quarantine/
```

Object and state files are sharded by the first two hexadecimal digest characters. All durable
files are immutable after publication.

## Object identity

All v1 object digests are 64-byte BLAKE2b-512 values. The object kind is part of the typed ID and
selects the storage directory. Structured values use jj's portable `ContentHash` rules:

- integers are little-endian;
- sequences hash their 64-bit length followed by their elements;
- enum variants hash a 32-bit ordinal followed by their fields;
- ordered fields hash in their declared semantic order; and
- unordered collections are sorted by their semantic ordering.

Files hash their raw bytes while streaming. Symlinks hash the UTF-8 target bytes. Structured
objects hash validated domain values, never their Protobuf encoding. Golden fixtures lock these
rules across platforms.

Metadata is stored in versioned Prost messages. Protobuf encoding is not canonical and changing an
encoding without changing its decoded semantic value does not change the object ID.

The normative language-neutral encoding and cross-language vectors are in
[Garami Semantic Hash V1](semantic-hash-v1.md).

## Object publication

An object writer:

1. creates a unique temporary file under `tmp/` on the repository filesystem;
2. streams and hashes the object while enforcing its size limit;
3. decodes and validates structured metadata;
4. compares the computed typed ID with any expected ID;
5. flushes and synchronizes the temporary file;
6. atomically renames it to its sharded destination; and
7. synchronizes the containing directory.

If another process wins the same object race, the loser verifies the existing object's semantics
and removes its temporary file. An existing object with different verified content is corruption.

## Repository state transactions

Each shared-ref transaction stores a complete immutable state snapshot containing:

- its parent state ID;
- sorted bookmarks and tags;
- request ID and request digest;
- actor DID and commit timestamp; and
- the applied ref delta.

V1 accepts only absent or resolved targets for new bookmark and tag values, although the format can
represent a full conflicted `RefTarget`.

Publication holds `locks/refs.lock`. The writer validates every expected ref target, writes and
synchronizes the new state, adds and synchronizes the new head marker, then removes the previous
head marker. A crash may therefore leave both parent and child markers but never a gap.

Readers choose the descendant when all visible heads form one ancestry chain. Multiple unrelated
heads fail closed and require `fsck`; they are never merged implicitly.

A request ID is idempotent. Repeating the same ID and request digest returns the recorded result.
Reusing an ID with a different digest is rejected.

## Reachability, integrity, and recovery

Reachability begins at every published bookmark and tag in the captured state. It follows commit
parents and predecessor IDs, root-tree merge terms, tree children, file and symlink IDs, and copy
history parents.

`fsck` verifies:

- filenames, typed IDs, and semantic hashes;
- decodability and domain invariants;
- sorted unique tree entries and sorted refs;
- all reachable dependencies;
- state ancestry and head recovery; and
- request-ID consistency.

Garbage collection removes only unreachable objects older than the configured grace threshold.
Temporary and unfinished push objects are unreachable and become eligible after the same grace
period. Derived copy indexes and traversal caches are disposable and rebuildable.

An export captures one state and exactly its reachable object closure. Import verifies all IDs and
dependencies before publishing the imported head. The archive is provider-neutral even though v1
ships only filesystem and in-memory repositories.

## Format evolution

The `format` file records object and repository-format major and minor versions. Readers reject an
unknown major. A minor may add ignorable metadata but cannot change semantic hashing, required
invariants, or publication ordering.
