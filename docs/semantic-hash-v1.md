# Garami Semantic Hash V1

This document defines the language-neutral byte stream used to compute Garami object IDs. It is
normative for object format 1.0. Implementations must decode and validate an object before hashing
its semantic value; hashing its Protobuf bytes is incorrect.

## Digest and typed IDs

The digest is BLAKE2b-512 with its standard 64-byte output and no key, salt, personalization, or
domain prefix. A typed object ID is `(kind, digest)`. The kind is not part of the digest input, but
it is part of identity and authorization checks.

Files hash their exact raw bytes. Symlinks hash the exact UTF-8 bytes of their target. Neither uses
the sequence-length prefix below. Trees, commits, and copy histories hash the structured semantic
encoding defined here.

## Primitive encoding

Values append bytes to one continuous BLAKE2b input in declared field order:

| Value | Bytes appended |
| --- | --- |
| `bool` | one byte: `00` for false, `01` for true |
| `u8` | the byte itself |
| `u32`, `i32` | four-byte little-endian two's-complement value |
| `u64`, `i64` | eight-byte little-endian two's-complement value |
| sequence | `u64` element count, then each element |
| byte string | sequence of `u8` |
| UTF-8 string | byte string containing exact UTF-8 bytes |
| tuple or struct | fields concatenated in the order listed |
| `None` | `u32(0)` |
| `Some(value)` | `u32(1)`, then `value` |
| enum variant | `u32` zero-based variant ordinal, then its fields |

Object IDs append their 64 digest bytes as a byte string, including the `u64(64)` length. Change
IDs append their 16 bytes as a byte string, including the `u64(16)` length.

## Trees

A tree hashes as a sequence of `(name, value)` tuples. Entries must be strictly increasing by the
raw Unicode scalar ordering used by UTF-8 Rust strings, names must be nonempty basenames without
`/`, and duplicate names are invalid.

`TreeValue` uses these zero-based discriminants and fields:

| Ordinal | Variant | Fields |
| --- | --- | --- |
| 0 | file | file ID, executable `bool`, copy identity |
| 1 | symlink | symlink ID |
| 2 | tree | child tree ID |
| 3 | opaque Git submodule | opaque byte string |

The file copy identity follows Jujutsu's placeholder convention, not the general `Option` encoding:
a present copy ID hashes as its 64-byte byte string, while no copy ID hashes as an empty byte
string (`u64(0)`). The executable bit is always present.

## Merge terms

A merge is a nonempty odd-length sequence whose semantic order alternates:

```text
add, remove, add, remove, ..., add
```

The wire messages store `removes` and `adds` separately. A verifier must reconstruct the
alternating semantic sequence before hashing. It must reject a merge unless `len(adds) =
len(removes) + 1`. Root-tree merge terms use tree IDs. Conflict-label merge terms use strings and
must have the same term count as a conflicted root tree. A resolved root tree has exactly one empty
label.

## Commits

A commit appends fields in this exact semantic order, which intentionally differs from Protobuf
field-number order:

1. parent commit ID sequence;
2. predecessor commit ID sequence;
3. root-tree merge;
4. conflict-label merge;
5. 16-byte change ID;
6. description;
7. author signature;
8. committer signature; and
9. optional secure signature.

A timestamp appends signed milliseconds since the Unix epoch and then the signed timezone offset
in minutes. A signature appends name, email, and timestamp. A secure signature appends the exact
signed-data byte string and then the signature byte string.

The bytes presented to a signer are the 64-byte BLAKE2b-512 digest of the complete commit semantic
value with `secure_signature = None`. They are stored verbatim in `SecureSignature.data`. The final
commit ID hashes the commit with `Some(SecureSignature)`, including both the exact signed data and
signature bytes.

## Copy histories

A copy-history node appends:

1. current repository-relative path as a UTF-8 string;
2. copy-parent ID sequence in stored order; and
3. opaque salt as a byte string.

The path is the empty root or a slash-separated relative path with no leading slash, trailing
slash, or empty component. Parent order and salt bytes are significant.

## Stored bodies and fixtures

Structured stored bodies begin with the eight bytes `47 4f 42 4a 00 00 00 01`, followed by the
corresponding `garami.v1` Protobuf message. Raw file and symlink bodies have no prefix. Protobuf is
only a transport and storage representation: decode, validate, then hash the semantic value above.

The canonical cross-language corpus is
[`crates/garami/testdata/semantic-hash-v1.json`](../crates/garami/testdata/semantic-hash-v1.json).
Each valid vector contains an exact stored `body_hex` and expected `semantic_id_hex`. It covers raw
files, UTF-8 symlinks, empty and nonempty copy histories, multi-parent copy chains and binary salt,
sorted trees, every `TreeValue`, executable files, placeholder and real copy IDs, opaque
submodules, resolved commits, conflicted merge terms and labels, parent and predecessor IDs,
change IDs, negative and positive timestamps, timezone offsets, signing bytes, and a secure
signature. Invalid vectors cover unsorted and duplicate tree entries.

Regenerate and verify the corpus from the Rust reference implementation with:

```sh
GARAMI_UPDATE_SEMANTIC_VECTORS=1 \
  cargo test -p garami semantic_hash_vectors_match_canonical_values
cargo test -p garami semantic_hash_vectors_match_canonical_values
(cd crates/garami/testdata && shasum -a 256 -c semantic-hash-v1.json.sha256)
```

Consumers should pin both the fixture digest and the schema digest documented in
[`crates/garami/proto/README.md`](../crates/garami/proto/README.md).
