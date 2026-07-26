use prost::Message;
use serde::Serialize;

use crate::encoding::{decode_object, encode_object};
use crate::protocol::v1 as wire;
use crate::{
    Commit, CommitId, CopyHistory, CopyId, Merge, NativeChangeId, ObjectId, ObjectKind, RepoPath,
    SecureSignature, Signature, StoredObject, Timestamp, Tree, TreeValue,
};

const METADATA_PREFIX: &[u8; 8] = b"GOBJ\0\0\0\x01";
const EXPECTED: &str = include_str!("../testdata/semantic-hash-v1.json");

#[derive(Serialize)]
struct Fixture {
    format: &'static str,
    object_format: Version,
    digest: &'static str,
    metadata_prefix_hex: String,
    vectors: Vec<Vector>,
    invalid_vectors: Vec<InvalidVector>,
}

#[derive(Serialize)]
struct Version {
    major: u32,
    minor: u32,
}

#[derive(Serialize)]
struct Vector {
    name: &'static str,
    kind: &'static str,
    body_hex: String,
    semantic_id_hex: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    signing_bytes_hex: Option<String>,
}

#[derive(Serialize)]
struct InvalidVector {
    name: &'static str,
    kind: &'static str,
    body_hex: String,
    error: &'static str,
}

#[test]
fn semantic_hash_vectors_match_canonical_values() {
    let fixture = fixture();
    for vector in &fixture.vectors {
        let kind = parse_kind(vector.kind);
        let body = hex::decode(&vector.body_hex).expect("fixture body is hexadecimal");
        let object = decode_object(kind, body).expect("fixture object decodes");
        assert_eq!(object.id().hex(), vector.semantic_id_hex);
    }
    for vector in &fixture.invalid_vectors {
        let kind = parse_kind(vector.kind);
        let body = hex::decode(&vector.body_hex).expect("fixture body is hexadecimal");
        assert!(decode_object(kind, body).is_err(), "{}", vector.name);
    }

    let actual = format!(
        "{}\n",
        serde_json::to_string_pretty(&fixture).expect("serialize fixtures")
    );
    if std::env::var_os("GARAMI_UPDATE_SEMANTIC_VECTORS").is_some() {
        let fixture_path =
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("testdata/semantic-hash-v1.json");
        std::fs::write(fixture_path, &actual).expect("write semantic hash fixtures");
    }
    if actual != EXPECTED {
        eprintln!("---BEGIN SEMANTIC HASH VECTORS---\n{actual}---END SEMANTIC HASH VECTORS---");
    }
    assert_eq!(actual, EXPECTED);
}

fn fixture() -> Fixture {
    let script = StoredObject::File(b"#!/bin/sh\nprintf 'native\\n'\n".to_vec());
    let symlink = StoredObject::Symlink("../src/\u{3b4}.rs".to_owned());
    let (copy_base, copy_other, copy_merge) = copy_objects();
    let (leaf_tree, all_values_tree, alternate_tree) =
        tree_objects(&script, &symlink, &copy_base, &copy_merge);
    let (resolved_commit, signed_commit, signing_bytes) =
        commit_objects(&leaf_tree, &all_values_tree, &alternate_tree);

    let objects = [
        ("raw-file", &script, None),
        ("utf8-symlink", &symlink, None),
        ("copy-root-empty-salt", &copy_base, None),
        ("copy-root-binary-salt", &copy_other, None),
        ("copy-two-parents", &copy_merge, None),
        ("empty-tree", &leaf_tree, None),
        ("tree-every-value", &all_values_tree, None),
        ("tree-alternate-file", &alternate_tree, None),
        ("resolved-commit", &resolved_commit, None),
        (
            "signed-conflicted-commit",
            &signed_commit,
            Some(hex::encode(signing_bytes)),
        ),
    ];

    Fixture {
        format: "garami-semantic-hash-v1",
        object_format: Version { major: 1, minor: 0 },
        digest: "BLAKE2b-512",
        metadata_prefix_hex: hex::encode(METADATA_PREFIX),
        vectors: objects
            .into_iter()
            .map(|(name, object, signing_bytes_hex)| vector(name, object, signing_bytes_hex))
            .collect(),
        invalid_vectors: invalid_tree_vectors(),
    }
}

fn copy_objects() -> (StoredObject, StoredObject, StoredObject) {
    let copy_base = StoredObject::Copy(CopyHistory {
        current_path: RepoPath::new("src/main.rs").expect("valid path"),
        parents: Vec::new(),
        salt: Vec::new(),
    });
    let copy_other = StoredObject::Copy(CopyHistory {
        current_path: RepoPath::new("src/lib.rs").expect("valid path"),
        parents: Vec::new(),
        salt: vec![0, 255, 16],
    });
    let copy_merge = StoredObject::Copy(CopyHistory {
        current_path: RepoPath::new("src/bin/app.rs").expect("valid path"),
        parents: vec![copy_id(&copy_base), copy_id(&copy_other)],
        salt: b"merge-copy".to_vec(),
    });
    (copy_base, copy_other, copy_merge)
}

fn tree_objects(
    script: &StoredObject,
    symlink: &StoredObject,
    copy_base: &StoredObject,
    copy_merge: &StoredObject,
) -> (StoredObject, StoredObject, StoredObject) {
    let leaf_tree = StoredObject::Tree(Tree::default());
    let all_values_tree = StoredObject::Tree(
        Tree::from_sorted_entries(vec![
            (
                "00-executable".to_owned(),
                TreeValue::File {
                    id: file_id(script),
                    executable: true,
                    copy_id: Some(copy_id(copy_merge)),
                },
            ),
            (
                "01-placeholder".to_owned(),
                TreeValue::File {
                    id: file_id(script),
                    executable: false,
                    copy_id: None,
                },
            ),
            (
                "02-symlink".to_owned(),
                TreeValue::Symlink(symlink_id(symlink)),
            ),
            ("03-tree".to_owned(), TreeValue::Tree(tree_id(&leaf_tree))),
            (
                "04-submodule".to_owned(),
                TreeValue::GitSubmodule(vec![
                    0xde, 0xad, 0xbe, 0xef, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15,
                ]),
            ),
        ])
        .expect("sorted tree"),
    );
    let alternate_tree = StoredObject::Tree(
        Tree::from_sorted_entries(vec![(
            "alternate".to_owned(),
            TreeValue::File {
                id: file_id(script),
                executable: false,
                copy_id: Some(copy_id(copy_base)),
            },
        )])
        .expect("sorted tree"),
    );
    (leaf_tree, all_values_tree, alternate_tree)
}

fn commit_objects(
    leaf_tree: &StoredObject,
    all_values_tree: &StoredObject,
    alternate_tree: &StoredObject,
) -> (StoredObject, StoredObject, [u8; 64]) {
    let resolved_commit = StoredObject::Commit(Box::new(Commit {
        parents: Vec::new(),
        predecessors: Vec::new(),
        root_tree: Merge::resolved(tree_id(all_values_tree)),
        conflict_labels: Merge::resolved(String::new()),
        change_id: NativeChangeId::from_bytes_exact([0x11; 16]),
        description: "initial native tree\n".to_owned(),
        author: signature("Alice", "alice@example.test", 1_700_000_000_123, -420),
        committer: signature("Build Bot", "bot@example.test", 1_700_000_001_456, 330),
        secure_signature: None,
    }));

    let mut signed_commit = Commit {
        parents: vec![
            commit_id(&resolved_commit),
            CommitId::from_digest([0x55; 64]),
        ],
        predecessors: vec![
            CommitId::from_digest([0x66; 64]),
            CommitId::from_digest([0x77; 64]),
        ],
        root_tree: Merge::from_terms(vec![
            tree_id(all_values_tree),
            tree_id(leaf_tree),
            tree_id(alternate_tree),
        ])
        .expect("conflicted tree merge"),
        conflict_labels: Merge::from_terms(vec![
            "left".to_owned(),
            "base".to_owned(),
            "right".to_owned(),
        ])
        .expect("conflict labels"),
        change_id: NativeChangeId::from_bytes_exact([0x22; 16]),
        description: "resolve \u{3b4} with exact signature bytes\n".to_owned(),
        author: signature("Carol", "carol@example.test", -123_456_789, 0),
        committer: signature("Dan", "dan@example.test", 1_800_000_000_999, 60),
        secure_signature: None,
    };
    let signing_bytes = signed_commit.signing_bytes();
    signed_commit.secure_signature = Some(SecureSignature {
        data: signing_bytes.to_vec(),
        signature: vec![0x30, 0x44, 0x02, 0x20, 0xaa, 0xbb, 0xcc, 0xdd],
    });
    let signed_commit = StoredObject::Commit(Box::new(signed_commit));
    (resolved_commit, signed_commit, signing_bytes)
}

fn vector(name: &'static str, object: &StoredObject, signing_bytes_hex: Option<String>) -> Vector {
    Vector {
        name,
        kind: object.kind().as_str(),
        body_hex: hex::encode(encode_object(object)),
        semantic_id_hex: object.id().hex(),
        signing_bytes_hex,
    }
}

fn invalid_tree_vectors() -> Vec<InvalidVector> {
    let file = wire::TreeValue {
        value: Some(wire::tree_value::Value::File(wire::FileValue {
            id: Some(wire::ObjectId {
                kind: wire::ObjectKind::File.into(),
                digest: vec![0x42; 64],
            }),
            executable: false,
            copy_id: Vec::new(),
        })),
    };
    let unsorted = wire::Tree {
        entries: vec![
            wire::TreeEntry {
                name: "z".to_owned(),
                value: Some(file.clone()),
            },
            wire::TreeEntry {
                name: "a".to_owned(),
                value: Some(file.clone()),
            },
        ],
    };
    let duplicate = wire::Tree {
        entries: vec![
            wire::TreeEntry {
                name: "same".to_owned(),
                value: Some(file.clone()),
            },
            wire::TreeEntry {
                name: "same".to_owned(),
                value: Some(file),
            },
        ],
    };
    vec![
        InvalidVector {
            name: "tree-unsorted",
            kind: "tree",
            body_hex: hex::encode(encode_wire_metadata(&unsorted)),
            error: "tree entries must be strictly sorted",
        },
        InvalidVector {
            name: "tree-duplicate",
            kind: "tree",
            body_hex: hex::encode(encode_wire_metadata(&duplicate)),
            error: "tree entry names must be unique",
        },
    ]
}

fn encode_wire_metadata(message: &impl Message) -> Vec<u8> {
    let mut bytes = METADATA_PREFIX.to_vec();
    message.encode(&mut bytes).expect("encode wire fixture");
    bytes
}

fn signature(name: &str, email: &str, millis: i64, offset: i32) -> Signature {
    Signature {
        name: name.to_owned(),
        email: email.to_owned(),
        timestamp: Timestamp {
            millis_since_epoch: millis,
            tz_offset_minutes: offset,
        },
    }
}

fn file_id(object: &StoredObject) -> crate::FileId {
    let ObjectId::File(id) = object.id() else {
        panic!("expected file")
    };
    id
}

fn symlink_id(object: &StoredObject) -> crate::SymlinkId {
    let ObjectId::Symlink(id) = object.id() else {
        panic!("expected symlink")
    };
    id
}

fn tree_id(object: &StoredObject) -> crate::TreeId {
    let ObjectId::Tree(id) = object.id() else {
        panic!("expected tree")
    };
    id
}

fn copy_id(object: &StoredObject) -> CopyId {
    let ObjectId::Copy(id) = object.id() else {
        panic!("expected copy")
    };
    id
}

fn commit_id(object: &StoredObject) -> CommitId {
    let ObjectId::Commit(id) = object.id() else {
        panic!("expected commit")
    };
    id
}

fn parse_kind(value: &str) -> ObjectKind {
    match value {
        "file" => ObjectKind::File,
        "symlink" => ObjectKind::Symlink,
        "tree" => ObjectKind::Tree,
        "commit" => ObjectKind::Commit,
        "copy" => ObjectKind::Copy,
        _ => panic!("unknown fixture object kind"),
    }
}
