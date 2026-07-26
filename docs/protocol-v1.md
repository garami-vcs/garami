# Garami Protocol V1

## Layering

Garami uses Tonic gRPC as its RPC and application-message layer, HTTP/2 as the network transport,
TLS for channel security, and Prost for message serialization. The bidirectional streams supply
framing, ordering, flow control, cancellation, and deadlines; Garami does not define another
network frame layer inside them.

Wire versions and object-format versions are negotiated separately. V1 requires matching major
versions and may negotiate additive named capabilities. There is no promise of supporting a
previous minor until two released minors exist.

## Limits

Object chunks are at most 1 MiB. Negotiation advertises the maximum object size, request size, and
concurrent streams. Both peers enforce the smaller applicable limit and reject a limit violation
before allocating the claimed size.

Each gRPC message is limited to 4 MiB. The v1 object format additionally limits raw UTF-8 symlink
targets to 2 MiB, encoded trees to 4 MiB, and encoded commits and copy histories to 1 MiB each.
File bodies have no format-level limit and remain streamed; the negotiated service limit bounds
their transfer.

V1 also caps request IDs at 256 bytes and each request at 4,096 ref selectors, ref updates, or
known reachable roots. A conflicted reference target contains at most 4,096 terms. Clients and
servers reject these counts before traversing or retaining their contents.

Every completed object is semantically decoded and its typed ID verified before it becomes visible
to a fetch transaction or push commit.

## Reference targets

Reference targets are encoded losslessly as a nonempty odd-length sequence of optional terms. Terms
alternate between additions and removals, beginning and ending with an addition. A term contains
either a 64-byte commit ID or an explicit absence marker, so conflicts such as delete-versus-move
survive a wire round trip.

Expected push targets may contain the complete conflicted form because they are comparison leases.
New targets in v1 must be either one commit term or one absence term; publishing a conflicted target
is rejected.

## Negotiate

`Negotiate` exchanges:

- repository identity and default bookmark;
- supported protocol and object-format versions;
- additive capabilities;
- server limits;
- the plain Knot service DID used as the service-auth audience;
- current bookmarks and tags; and
- current repository-state ID.

An incompatible major returns a failed-precondition status with both supported major versions.

## Fetch

The client starts `Fetch` with selected published refs, the state it previously observed, and known
reachable roots. The server computes only the closure reachable from the selected refs and streams
missing objects in bounded chunks, followed by the captured state and refs.

The server retains that captured fetch plan for the stream and checks every object read against its
selected closure. A concurrent fetch selecting a different closure from the same repository state
does not widen the first request's authority.

The protocol deliberately has no arbitrary read-object RPC. A client cannot fetch an unreachable
object merely by knowing or guessing its ID. Objects uploaded by an abandoned push remain
unreachable and are not fetchable.

The client writes and verifies all received objects first. It then applies remote-ref observations
through a normal local jj transaction and three-way merge. Disconnecting before that transaction
leaves the prior remote view intact.

## Push

The first `Push` message contains:

- repository identity;
- an unpredictable idempotency request ID;
- the expected repository-state ID; and
- atomic expected/new bookmark and tag targets.

The server responds with the currently missing reachable object IDs. After each object is verified,
its metadata can reveal more dependencies, so the server sends another missing-object response.
This response is sent even when its list is empty, making it an unambiguous acknowledgement and
round delimiter. The client repeats these iterative rounds until the server reports no missing
objects, then sends a finish marker. The server verifies the complete closure, authorizes the
actor, acquires the repository ref lock, and compares every expected target atomically.

If a lease is stale, no ref changes and the result includes the actual targets. The client must
fetch and reconcile before retrying. If the transaction commits, retrying the same request ID and
payload returns the committed result. Reusing the ID for a different payload is invalid.

## Authentication

Clone and fetch are public in v1. Before push, Ukemi uses its authenticated PDS session to request a
short-lived service-auth JWT whose audience is the service DID returned by `Negotiate` and whose
method is `sh.tangled.repo.push`. The audience is the plain Knot DID, without a service fragment,
and is not a client-supplied Ashi actor identity.

Ashi forwards the bearer token to Knot's loopback `/ashi/authorize` API. Knot verifies signature,
audience, method, expiry, nonce or replay state, and repository RBAC. Ashi records only the actor
DID returned by Knot. Immediately before committing refs, Ashi calls Knot's private loopback
`/push-allowed?user=<actorDid>&repo=<repoDid>` endpoint to revalidate current RBAC; the replay-once
authorization endpoint is never reused.

OAuth refresh tokens, DPoP private keys, and sessions live in the OS credential store or an
explicit credential-command integration. They never appear in repository configuration or Garami
objects.

## Local-state exclusion

The protocol never serializes jj operations, views, workspace records, local remote-tracking
decisions, indexes, or working-copy state. Protocol conformance tests inspect every message to keep
this exclusion enforceable.
