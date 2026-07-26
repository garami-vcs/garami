# Garami Protocol V1

## Layering

Garami uses Tonic gRPC as its RPC and application-message layer, HTTP/2 as the network transport,
TLS for channel security, and Prost for message serialization. The bidirectional streams supply
framing, ordering, flow control, cancellation, and deadlines; Garami does not define another
network frame layer inside them.

Wire versions and object-format versions are negotiated separately. V1 requires matching major
versions and may negotiate additive named capabilities. Protocol 1.1 adds selective fetch without
changing object format 1.0. There is no promise of supporting a previous minor until two released
minors exist.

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

### Eager fetch

Clients that do not offer and receive `selective-reachability-fetch` use the original eager mode.
They send `FetchStart` and half-close their request stream. The server streams the complete missing
closure in plan order and then `FetchComplete`. This is the unchanged Ukemi behavior.

### Selective reachability fetch

A protocol 1.1 client opts in by offering `selective-reachability-fetch` during `Negotiate` and
checking that the response contains it. It sends the same `FetchStart`, but follows it with one or
more `FetchRequest.missing_object` continuations instead of immediately half-closing.

`FetchStart` still selects advertised refs, checks `expected_state_id`, computes the exact reachable
closure after applying `known_roots`, and captures and pins that plan. It does not eagerly stream
the plan once the first continuation selects selective mode. Each continuation:

- must contain a valid typed ID that is present in that exact plan;
- is rejected if the same object was already requested in the stream;
- streams exactly one complete, noninterleaved object before the next request is processed; and
- counts its bytes against the negotiated object and request limits.

A selective stream accepts at most 4,096 object requests. The existing 4 MiB message cap, object
cap, aggregate request cap, 60-second idle timeout, cancellation handling, and service-wide stream
concurrency semaphore also apply. Client half-close sends `FetchComplete` with the captured state
and refs and releases the fetch plan. Disconnect, timeout, or error releases it without completing.

The first continuation is the wire-compatible mode signal because the existing bidirectional
schema already contains `missing_object`. An old client half-closes after `FetchStart` and remains
eager. A selective client must not send a second `FetchStart`.

The protocol deliberately has no arbitrary read-object RPC. A client cannot fetch an unreachable
object merely by knowing or guessing its ID. Objects uploaded by an abandoned push remain
unreachable and are not fetchable. A `missing_object` is only a continuation within the pinned
plan; possession of an ID is never standalone read authority. Garami does not expose `GetObject`.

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
