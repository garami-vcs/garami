# Design Log

This is the story of how Garami was designed and built: what was asked for, which options were
considered, what changed along the way, and what was left undone. It was reconstructed in December
2026 from the original working sessions, which all took place on 26 July 2026.

The work was directed by Josh McKinney and carried out mostly by coding agents. Where it matters,
this log separates what Josh asked for or chose from what the agents recommended or discovered.

For the result rather than the reasoning, see the [change guide](change-guide.md) and the
[architecture](architecture.md).

## The question

Jujutsu (jj) normally stores its data in a Git repository, and servers such as
[Tangled](https://tangled.org) host that Git repository. Some of jj's model has to be squeezed into
Git along the way. Garami asks what hosting looks like if jj's own model is the stored and
transmitted format, with no Git repository on either side.

The starting brief from Josh was:

- a Tangled knot server that hosts native jj data (Ashi);
- a jj backend and protocol layer (Ukemi);
- a parent crate for whatever the two share (Garami);
- fully offline local work, as jj has today with its Git backend; and
- a run through to a finished product, with parallel work where sensible, rather than a series of
  milestones needing approval.

The brief also carried some tentative technology choices: gRPC, SQLite through SQLx, Tokio, Axum, and
sans-I/O protocol cores. Several came with explicit doubts, and questioning them shaped much of the
design. It also pointed out that neither jj nor Tangled has a complete specification, so the code
would have to serve as one, and suggested comparing behavior against an oracle.

An early clarification fixed the meaning of "native": not merely avoiding a visible `.git` directory,
but having no Git backend at all.

## Names

Tangled calls a server a *knot*, jj is short for Jujutsu, and grappling ties people in knots.
*Ashi-garami* is a family of leg entanglements, which gave the ecosystem (Garami) and the server
(Ashi) their names.

*Ukemi* is the skill of responding correctly and safely to an attack, using rolls, breaks, or flips.
It suits a client that receives remote state and reconciles it. The crate was briefly planned as
`uke`, but Josh kept `ukemi` for the crate and chose `jj uke` over `jj native` for the command.

## How the design changed

### What crosses the wire

The first sketches treated jj's operation history as data the server might store and exchange.
Reading the jj source ruled that out. Its operation store documents operations and views as local
state that is not meant to be exchanged between repositories, and views include workspace and
remote-tracking details.

The resulting boundary is the most important decision in the project:

| Shared | Local only |
| --- | --- |
| Files, symlinks, trees, commits, copy histories | Operations and views |
| Change IDs, predecessors, conflicts, signatures | Undo and redo history |
| Bookmarks and tags | Workspaces and working copies |
| Immutable repository states | Remote tracking and indexes |

Receiving changes is recorded as a new local operation on each machine. The cost is that Garami does
not synchronize everything in a jj repository: a second machine does not see the first one's
operation log.

Two intermediate ideas were dropped:

- **A separate table of evolution edges.** Native commits already carry predecessor IDs.
- **Server-side "publications" for unnamed revisions.** `jj git push` already has useful meanings for
  `--revision`, `--change`, and `--named`, so bookmarks and tags stayed the only published roots.

### Offline first

A backend that talks to the network directly would break ordinary jj commands when offline. Ukemi
therefore reads and writes a complete local Garami store. Only `jj uke clone`, `fetch`, `push`, and
`auth login` use the network.

### SQLite, then files

The first full plan put objects, refs, and metadata in one SQLite database per repository. Josh then
asked whether there was a good approach without SQLite, suspecting that the requirement had been
overspecified, and asked for the rest of the plan to be checked for the same problem.

Two independent reviews agreed that SQLite was standing in for the real requirements, which were
durability, atomic updates, and safe concurrent access. They compared these options:

| Option | Finding |
| --- | --- |
| Filesystem objects and state files | Streams large files and supports independent jj processes without a daemon |
| SQLite | Workable, but mixes large immutable content with a small amount of mutable state |
| LMDB | The strongest database alternative, but a poor fit for streaming very large files |
| redb, Fjall, RocksDB | Their process restrictions conflict with several jj commands running at once |

One review proposed redb for a small server-side ledger. The final design avoided even that by making
each ref update an immutable snapshot published under a file lock. This resembles how jj's own
operation store already works.

The same review removed other premature commitments: a generic database-provider layer, a promise to
support the previous minor version before any version existed, required changes to jj before a need
was shown, and a new Tangled record type.

### gRPC and SSH

The brief assumed that jj already used gRPC. It does not: it uses Prost to serialize protobuf messages
on disk. Josh's underlying wish was to reuse that serialization instead of inventing one, and to drop
SSH from the first version.

gRPC over HTTPS stayed, for different reasons. Tonic provides streaming, flow control, deadlines, and
cancellation on top of the same Prost messages, so only one protocol had to be designed.

Removing SSH had a consequence. Tangled authorizes Git pushes with SSH keys, so native pushes needed
another route. The choice was AT Protocol OAuth in the jj client, which then obtains a short-lived
service token for each push.

### Hashing meaning, not bytes

Protobuf encoding is not canonical, so hashing encoded messages would tie object identity to an
encoder. Object IDs instead hash the decoded values using jj's `ContentHash` rules and BLAKE2b-512.
Golden test vectors pin the results.

This paid off later, when Go code in Tangled had to verify the same IDs independently.

### Tangled's role

An early direction was for Ukemi and Ashi to communicate without any AT Protocol involvement. That
held for repository data, which moves directly between them. Identity and permissions were a different
matter, and reusing Tangled for those avoided inventing another account system.

The first plan used a separate record type for jj repositories. On closer reading, Tangled's existing
repository record was already generic, covering ownership, collaborators, and identity. Adding an
optional `vcs` field was much smaller. A missing value means Git, so old records keep working.

Ashi remained a separate process because Knot is written in Go and Ashi in Rust. Knot manages
repository lifecycle through a private socket.

## Choices made by Josh

These questions were put to Josh during planning. The table shows the final answers.

| Question | Choice | Alternatives offered |
| --- | --- | --- |
| jj integration | Extend the normal `jj` command | Maintained fork, companion tool |
| Ashi deployment | Separate service managed by Knot | Built into Knot, standalone first |
| Target | Production-quality single node | Beta, high availability |
| Persistence | Filesystem | SQLite for metadata, decide after experiments |
| Scale | Durable and correct, with no object-count target | Team-scale or large-host benchmarks |
| Transport | HTTPS only, reusing Prost messages | SSH as well |
| Push selection | Match `jj git push` | Separate publication roots, names only |
| Login | AT Protocol OAuth built in | External credential command, Knot tokens |
| Reads | Public | Private repositories, authenticated reads |

Web browsing was initially excluded. Josh added it after seeing a working repository with an empty
page in Tangled.

## Building it

### Shared contract, then parallel work

The object model, protocol, and repository layout came first. Three lanes then worked in parallel:
storage, the jj client, and Ashi with its Tangled integration. A fourth line of work built the
comparison harness.

The lanes passed their own tests well before anything worked end to end. Partway through, the estimate
was about 60–65% of the code but only 45% of the outcome: clone, fetch, and push were still missing.
Most of the interesting bugs appeared only when the parts were joined.

The results were eventually consolidated into one change per repository. An audit of the old lanes
found a single omission, three obsolete files that should have been deleted.

### Problems found on the way

**Conflicted refs lost information.** The first wire format dropped the "absent" side of conflicts
such as delete versus move. Targets became an alternating list of optional terms, which represents
every jj conflict. Pushes may compare against a conflicted target, but may not publish one.

**Conflicts were modeled in the wrong place.** Early schemas put conflicts inside tree entries.
Current jj represents them as a merge of root trees on the commit, with labels.

**Rename could overwrite.** Plain POSIX rename can replace an existing file. Object publication needed
an atomic operation that refuses to overwrite.

**Garbage collection could race a push.** An unfinished push has objects that no ref reaches yet.
Active pushes now prevent their objects from being collected, and abandoned uploads are cleaned up.

**Sizes were trusted too early.** Limits on symlinks, trees, commits, messages, and repeated fields are
now checked before allocating or decoding.

**The token audience was wrong.** The service token must name the Knot's plain DID. `#tangled_ashi`
identifies the endpoint in the DID document and does not belong in the audience.

**Authorization tokens could be replayed.** The authorization endpoint accepts a token once. Since a
push can take a while, Ashi asks Knot about current permissions again immediately before updating
refs.

**The client trusted no certificates.** HTTPS was enforced, but no root certificates were enabled in
the TLS client. Fixing this also added `JJ_UKE_EXTRA_CA` for private certificate authorities, without
any option to turn verification off.

**The jj command had no Tokio runtime.** jj drives commands with a simple blocking executor. The first
live clone panicked because the network stack needed Tokio. `jj uke` now creates its own runtime.

**The oracle was wrong, too.** A comparison failure first looked like a Ukemi bug. In fact, the script
searched for `beta` when jj stores `beta` followed by a newline. Path handling in the script needed
two further fixes before the backends compared as equal.

### Trying it by hand

An automated acceptance run passed: create, clone, push, re-clone, delete, and restore. Josh then tried
the system manually, which exposed gaps the run had bypassed:

1. Caddy's one-line proxy command spoke HTTP/1 to Ashi and returned a 502. It needed an explicit `h2c`
   upstream.
2. A repository created directly in Ashi could be cloned but not pushed to, since Knot had no record of
   its owner.
3. Tangled's web form had no way to create a jj repository. The acceptance run had called the API
   directly.
4. OAuth login rejected `localhost` and required `127.0.0.1`.
5. Knot's configured hostname omitted the port, so its identity did not match the token's audience.
6. The repository page called Git endpoints, failed, and claimed that the Knot was unreachable.
7. A cloned remote had no account, and adding one meant recreating the remote. This led to
   `jj uke remote set-account`.

After those fixes, Josh created a repository in the local Tangled web app and pushed to it. A separate
clone returned the same commit and file.

### Adding web browsing

Fetch sent everything reachable from a bookmark. That suits a clone, but would mean downloading a
whole history to show one file. The design went through three positions in quick succession:

1. Add a new `Browse` RPC that accepts refs and paths.
2. Use the existing fetch unchanged, with a disk cache and size limits.
3. Keep the existing messages, but let a client ask for individual objects within a fetch.

The third won. Ashi first fixes the exact set of objects reachable from the chosen ref. The client can
then request objects one at a time, but only from that set. This became protocol 1.1. No general "read
object by ID" call was added, so knowing an ID never grants access to unpublished data.

Tangled verifies every object in Go, so the hashing rules needed a written
[specification](semantic-hash-v1.md) and shared test vectors.

## What was shown to work

Demonstrated in July 2026 on one development machine:

- offline jj use with no Git repository or Git process;
- matching Git-backed and Ukemi-backed results for a small history, including undo and redo;
- clone and fetch over HTTPS, and authenticated push, through Tangled's permission checks;
- creating a repository in the web app and browsing its history and files; and
- delete, restore, and retained data.

In December 2026 the Garami tests, the jj fork's `jj uke` tests, the offline comparison, and the
relevant Tangled package tests were rerun and passed. The complete networked setup was not rerun.

## What was not done

The original plan set a higher bar than the finished work met. Anyone building on this should know
that these were planned but have no corresponding automated test here:

- stopping the process at every write, sync, and rename boundary;
- races between several independent processes, beyond tests with multiple open handles;
- streaming a file of 1 GiB or more under a memory limit;
- property-based testing and fuzzing;
- disconnecting and retrying at every protocol message; and
- the full set of [oracle scenarios](oracle-scenarios.md). The script covers only a small subset.

Other gaps:

- It has never been deployed. The NixOS package was syntax-checked but not built.
- There has been no independent security review.
- Built-in login supports macOS and Windows only. Linux needs an external credential command.
- Pull requests, search, CI, diffs, forks, and imports are unavailable for native repositories.
- Objects are stored as individual files. There are no packs, and large repositories were not measured.

## Looking back

Tangled released a Rust knot server shortly after this experiment. Ashi integrates with the older Go
server, and Josh's view is that similar work should now start from the Rust one.

The parts most likely to be useful elsewhere are independent of Tangled:

- the boundary between shared and local jj state;
- hashing decoded values, with test vectors shared across languages;
- representing ref updates as immutable snapshots;
- fetching objects only within a fixed, reachable set; and
- comparing a new backend with jj's Git backend.
