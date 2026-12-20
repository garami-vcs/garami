# Reimplementing Garami

This is a short guide to the ideas behind Garami for anyone building something similar, in any
language. The [design log](design-log.md) explains how these ideas came about, and the
[change guide](change-guide.md) shows where this implementation puts them.

## Principles

1. **Share repository data, not local state.** Files, trees, commits, change IDs, predecessors,
   conflicts, copy histories, bookmarks, and tags go over the wire. The operation log, undo history,
   workspaces, remote tracking, and indexes never do.
2. **Work offline first.** The client has a complete local store. Only clone, fetch, push, and login
   use the network.
3. **Hash the meaning, not the bytes.** Object IDs come from decoded values rather than their protobuf
   encoding, so any language can compute the same IDs.
4. **Never change an object.** Updating refs publishes a new snapshot of all bookmarks and tags in one
   atomic step.
5. **Knowing an ID does not grant access.** Clients can read only what is reachable from a published
   bookmark or tag.

## Implementation outline

**Storage** is ordinary files: one per object, plus the ref snapshots. A lock protects ref updates.
There is no database.

**The protocol** has three calls:

- `Negotiate` returns the supported versions, limits, and current refs.
- `Fetch` sends the objects reachable from the chosen refs. A client can instead request objects one at
  a time from that same set, which is how the web app avoids downloading a whole history.
- `Push` says which value each ref is expected to have and what it should become. The server asks for
  missing objects until it has everything and verifies them. It then updates every ref or none.

**Identity and permissions** stay outside the repository server. Tangled's knot handles accounts and
access, and Ashi asks it who is pushing and whether they are allowed. It asks about permission again
just before updating the refs.

## Suggested order

This order is a suggestion for a new implementation, not the order in which Garami was built.

1. **Objects and hashing.** Implement the [semantic hash](semantic-hash-v1.md) and pass the
   [test vectors](../crates/garami/testdata/semantic-hash-v1.json) before anything else.
2. **Storage.** Follow the [repository format](repository-format-v1.md), especially the order of steps
   when publishing objects and refs. Clients never see a server's files, so
   the layout itself can differ.
3. **Fetch.** Implement `Negotiate` and `Fetch` from the [protocol](protocol-v1.md) and its
   [schema](../crates/garami/proto/garami/v1/repository.proto).
4. **Push.** Add uploads, expected ref values, and safe retries.
5. **Authentication.** Add it last, but before exposing push to a network.

The [jj-uke](https://github.com/garami-vcs/jj-uke) fork can act as a client to test a server against.

## Before relying on it

Garami is an unmaintained experiment. Its formats carry no compatibility guarantee, and several
planned crash, concurrency, and large-file tests were never written. See
[what was not done](design-log.md#what-was-not-done).

Ashi also integrates with Tangled's older Go knot server. New work on Tangled should start from its Rust
server instead.
