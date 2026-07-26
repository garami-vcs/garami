use std::collections::{BTreeSet, VecDeque};

use crate::object::{ObjectId, StoredObject, TreeValue};
use crate::state::RefTarget;

pub(crate) fn reachable_from_targets<E>(
    targets: impl IntoIterator<Item = RefTarget>,
    mut read: impl FnMut(ObjectId) -> Result<StoredObject, E>,
) -> Result<BTreeSet<ObjectId>, E> {
    let roots = targets
        .into_iter()
        .flat_map(|target| target.commit_ids().copied().collect::<Vec<_>>())
        .map(ObjectId::Commit)
        .collect::<Vec<_>>();
    reachable_from_objects(roots, &mut read)
}

pub(crate) fn reachable_from_objects<E>(
    roots: impl IntoIterator<Item = ObjectId>,
    mut read: impl FnMut(ObjectId) -> Result<StoredObject, E>,
) -> Result<BTreeSet<ObjectId>, E> {
    let mut reachable = BTreeSet::new();
    let mut pending = VecDeque::from_iter(roots);

    while let Some(id) = pending.pop_front() {
        if !reachable.insert(id) {
            continue;
        }
        match read(id)? {
            StoredObject::File(_) | StoredObject::Symlink(_) => {}
            StoredObject::Tree(tree) => {
                for (_, value) in tree.entries() {
                    match value {
                        TreeValue::File { id, copy_id, .. } => {
                            pending.push_back(ObjectId::File(*id));
                            if let Some(copy_id) = copy_id {
                                pending.push_back(ObjectId::Copy(*copy_id));
                            }
                        }
                        TreeValue::Symlink(id) => {
                            pending.push_back(ObjectId::Symlink(*id));
                        }
                        TreeValue::Tree(id) => {
                            pending.push_back(ObjectId::Tree(*id));
                        }
                        // A submodule commit is intentionally opaque to a native repository.
                        TreeValue::GitSubmodule(_) => {}
                    }
                }
            }
            StoredObject::Commit(commit) => {
                let commit = *commit;
                pending.extend(commit.parents.into_iter().map(ObjectId::Commit));
                pending.extend(commit.predecessors.into_iter().map(ObjectId::Commit));
                pending.extend(commit.root_tree.terms().iter().copied().map(ObjectId::Tree));
            }
            StoredObject::Copy(copy) => {
                pending.extend(copy.parents.into_iter().map(ObjectId::Copy));
            }
        }
    }

    Ok(reachable)
}

pub(crate) fn reachable_with_dependencies<E>(
    roots: impl IntoIterator<Item = ObjectId>,
    mut dependencies: impl FnMut(ObjectId) -> Result<Vec<ObjectId>, E>,
) -> Result<BTreeSet<ObjectId>, E> {
    let mut reachable = BTreeSet::new();
    let mut pending = VecDeque::from_iter(roots);

    while let Some(id) = pending.pop_front() {
        if !reachable.insert(id) {
            continue;
        }
        pending.extend(dependencies(id)?);
    }

    Ok(reachable)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::reachable_from_targets;
    use crate::{
        Commit, CopyHistory, Merge, NativeChangeId, ObjectId, RefTarget, RepoPath, Signature,
        StoredObject, Timestamp, Tree, TreeValue,
    };

    #[test]
    fn reachability_follows_commit_tree_file_and_copy_edges() {
        let file = StoredObject::File(b"file".to_vec());
        let ObjectId::File(file_id) = file.id() else {
            unreachable!()
        };
        let copy = StoredObject::Copy(CopyHistory {
            current_path: RepoPath::new("file").expect("valid path"),
            parents: vec![],
            salt: vec![],
        });
        let ObjectId::Copy(copy_id) = copy.id() else {
            unreachable!()
        };
        let tree = StoredObject::Tree(
            Tree::new(vec![(
                "file".to_owned(),
                TreeValue::File {
                    id: file_id,
                    executable: false,
                    copy_id: Some(copy_id),
                },
            )])
            .expect("valid tree"),
        );
        let ObjectId::Tree(tree_id) = tree.id() else {
            unreachable!()
        };
        let signature = Signature {
            name: String::new(),
            email: String::new(),
            timestamp: Timestamp {
                millis_since_epoch: 0,
                tz_offset_minutes: 0,
            },
        };
        let commit = StoredObject::Commit(Box::new(Commit {
            parents: vec![],
            predecessors: vec![],
            root_tree: Merge::resolved(tree_id),
            conflict_labels: Merge::resolved(String::new()),
            change_id: NativeChangeId::from_bytes_exact([1; 16]),
            description: String::new(),
            author: signature.clone(),
            committer: signature,
            secure_signature: None,
        }));
        let ObjectId::Commit(commit_id) = commit.id() else {
            unreachable!()
        };
        let objects = BTreeMap::from([
            (ObjectId::File(file_id), file),
            (ObjectId::Copy(copy_id), copy),
            (ObjectId::Tree(tree_id), tree),
            (ObjectId::Commit(commit_id), commit),
        ]);

        let reachable = reachable_from_targets([RefTarget::normal(commit_id)], |id| {
            Ok::<_, ()>(objects.get(&id).expect("object exists").clone())
        })
        .expect("walk succeeds");

        assert_eq!(reachable, objects.keys().copied().collect());
    }
}
