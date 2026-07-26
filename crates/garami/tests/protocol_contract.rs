//! Invariants which keep local jj state and extra RPCs out of the public protocol.

const SCHEMA: &str = include_str!("../proto/garami/v1/repository.proto");

#[test]
fn public_data_plane_has_exactly_three_rpcs() {
    let rpcs: Vec<_> = SCHEMA
        .lines()
        .map(str::trim)
        .filter(|line| line.starts_with("rpc "))
        .collect();

    assert_eq!(
        rpcs,
        [
            "rpc Negotiate(NegotiateRequest) returns (NegotiateResponse);",
            "rpc Fetch(stream FetchRequest) returns (stream FetchResponse);",
            "rpc Push(stream PushRequest) returns (stream PushResponse);",
        ]
    );
}

#[test]
fn selective_fetch_reuses_plan_scoped_bidirectional_fetch() {
    let fetch_request = SCHEMA
        .split("message FetchRequest")
        .nth(1)
        .expect("FetchRequest message")
        .split('}')
        .next()
        .expect("FetchRequest body");

    assert!(fetch_request.contains("FetchStart start"));
    assert!(fetch_request.contains("ObjectId missing_object"));
    assert!(!SCHEMA.contains("GetObject"));
}

#[test]
fn wire_schema_excludes_jj_local_state() {
    for local_concept in [
        "Operation",
        "OpStore",
        "OpHeads",
        "Workspace",
        "WorkingCopy",
        "RemoteTracking",
        "IndexStore",
    ] {
        assert!(
            !SCHEMA.contains(local_concept),
            "{local_concept} is local jj state and must not enter the Garami wire schema"
        );
    }
}

#[test]
fn wire_and_object_versions_are_negotiated_independently() {
    assert!(SCHEMA.contains("repeated ProtocolVersion protocol_versions"));
    assert!(SCHEMA.contains("repeated ProtocolVersion object_versions"));
    assert!(SCHEMA.contains("ProtocolVersion protocol_version"));
    assert!(SCHEMA.contains("ProtocolVersion object_version"));
}

#[test]
fn push_has_no_client_supplied_actor_identity() {
    let push_start = SCHEMA
        .split("message PushStart")
        .nth(1)
        .expect("PushStart message")
        .split('}')
        .next()
        .expect("PushStart body");

    assert!(!push_start.contains("actor"));
    assert!(!push_start.contains("did"));
}

#[test]
fn repository_state_records_authenticated_actor_and_idempotency_digest() {
    let state = SCHEMA
        .split("message RepositoryState")
        .nth(1)
        .expect("RepositoryState message")
        .split('}')
        .next()
        .expect("RepositoryState body");

    assert!(state.contains("bytes request_id"));
    assert!(state.contains("bytes request_digest"));
    assert!(state.contains("string actor_did"));
}
