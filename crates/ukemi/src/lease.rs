use std::collections::{BTreeMap, BTreeSet};
use std::error::Error;
use std::fmt;

/// Identifies a published reference independently of a storage backend.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct RefKey {
    /// The reference family.
    pub kind: RefKind,
    /// The unqualified bookmark or tag name.
    pub name: String,
}

/// The reference families publishable in protocol version 1.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum RefKind {
    /// A Jujutsu bookmark.
    Bookmark,
    /// A Jujutsu tag.
    Tag,
}

/// A backend-neutral Jujutsu reference target.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct RefTarget {
    /// Terms removed by the merge.
    pub removes: Vec<Vec<u8>>,
    /// Terms added by the merge.
    pub adds: Vec<Vec<u8>>,
}

impl RefTarget {
    /// Creates an absent target.
    #[must_use]
    pub const fn absent() -> Self {
        Self {
            removes: Vec::new(),
            adds: Vec::new(),
        }
    }

    /// Creates a resolved target pointing to one commit ID.
    #[must_use]
    pub fn resolved(commit_id: impl Into<Vec<u8>>) -> Self {
        Self {
            removes: Vec::new(),
            adds: vec![commit_id.into()],
        }
    }

    /// Returns whether v1 accepts this as a new push target.
    #[must_use]
    pub fn is_resolved_or_absent(&self) -> bool {
        self.removes.is_empty() && self.adds.len() <= 1
    }
}

/// One atomic reference update with its force-with-lease expectation.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RefUpdate {
    /// The reference being updated.
    pub key: RefKey,
    /// The target last observed by the client.
    pub expected: RefTarget,
    /// The resolved or absent target to publish.
    pub target: RefTarget,
}

/// Selectors accepted by `jj uke push`.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct PublicationSelection {
    /// Explicit bookmark names.
    pub bookmarks: BTreeSet<String>,
    /// Explicit tag names.
    pub tags: BTreeSet<String>,
    /// Revsets whose pointed-to bookmarks and tags should be selected.
    pub revisions: Vec<String>,
    /// Change IDs that should receive generated bookmarks.
    pub changes: Vec<String>,
    /// `name=revision` bookmark definitions.
    pub named: Vec<String>,
    /// Select every local bookmark and tag.
    pub all: bool,
    /// Select every tracked bookmark and tag.
    pub tracked: bool,
    /// Select deleted tracked bookmarks and tags.
    pub deleted: bool,
}

impl PublicationSelection {
    /// Returns whether no publication behavior was selected.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.bookmarks.is_empty()
            && self.tags.is_empty()
            && self.revisions.is_empty()
            && self.changes.is_empty()
            && self.named.is_empty()
            && !self.all
            && !self.tracked
            && !self.deleted
    }
}

/// Applies a multi-ref update only if every expected target is current.
///
/// The map is unchanged when any lease is stale or any new target is
/// conflicted.
///
/// # Errors
///
/// Returns [`LeaseError::Stale`] with every actual stale target, or
/// [`LeaseError::ConflictedTarget`] when v1 cannot publish a requested target.
pub fn apply_with_leases(
    current: &mut BTreeMap<RefKey, RefTarget>,
    updates: &[RefUpdate],
) -> Result<(), LeaseError> {
    for update in updates {
        if !update.target.is_resolved_or_absent() {
            return Err(LeaseError::ConflictedTarget {
                key: update.key.clone(),
            });
        }
    }

    let stale: Vec<_> = updates
        .iter()
        .filter_map(|update| {
            let actual = current
                .get(&update.key)
                .cloned()
                .unwrap_or_else(RefTarget::absent);
            (actual != update.expected).then(|| StaleLease {
                key: update.key.clone(),
                actual,
            })
        })
        .collect();
    if !stale.is_empty() {
        return Err(LeaseError::Stale(stale));
    }

    for update in updates {
        if update.target == RefTarget::absent() {
            current.remove(&update.key);
        } else {
            current.insert(update.key.clone(), update.target.clone());
        }
    }
    Ok(())
}

/// The actual target of a stale reference lease.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StaleLease {
    /// The stale reference.
    pub key: RefKey,
    /// The server's current target.
    pub actual: RefTarget,
}

/// Reports why an atomic publication was rejected.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum LeaseError {
    /// One or more expected targets were stale.
    Stale(Vec<StaleLease>),
    /// Protocol v1 cannot publish a conflicted target.
    ConflictedTarget {
        /// The reference whose requested target was conflicted.
        key: RefKey,
    },
}

impl fmt::Display for LeaseError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Stale(stale) => write!(
                formatter,
                "{} reference lease(s) are stale; fetch and reconcile before retrying",
                stale.len()
            ),
            Self::ConflictedTarget { key } => {
                write!(
                    formatter,
                    "cannot publish conflicted {:?} target {:?}",
                    key.kind, key.name
                )
            }
        }
    }
}

impl Error for LeaseError {}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::{LeaseError, RefKey, RefKind, RefTarget, RefUpdate, apply_with_leases};

    fn bookmark(name: &str) -> RefKey {
        RefKey {
            kind: RefKind::Bookmark,
            name: name.to_owned(),
        }
    }

    #[test]
    fn stale_multi_ref_push_changes_nothing() {
        let main = bookmark("main");
        let release = bookmark("release");
        let old = RefTarget::resolved(b"old".to_vec());
        let actual = RefTarget::resolved(b"actual".to_vec());
        let mut current = BTreeMap::from([
            (main.clone(), old.clone()),
            (release.clone(), actual.clone()),
        ]);
        let before = current.clone();
        let updates = [
            RefUpdate {
                key: main,
                expected: old.clone(),
                target: RefTarget::resolved(b"new".to_vec()),
            },
            RefUpdate {
                key: release.clone(),
                expected: old,
                target: RefTarget::absent(),
            },
        ];

        let error = apply_with_leases(&mut current, &updates).unwrap_err();

        assert_eq!(current, before);
        assert_eq!(
            error,
            LeaseError::Stale(vec![super::StaleLease {
                key: release,
                actual,
            }])
        );
    }

    #[test]
    fn matching_leases_commit_every_ref_together() {
        let main = bookmark("main");
        let release = bookmark("release");
        let old = RefTarget::resolved(b"old".to_vec());
        let new = RefTarget::resolved(b"new".to_vec());
        let mut current =
            BTreeMap::from([(main.clone(), old.clone()), (release.clone(), old.clone())]);
        let updates = [
            RefUpdate {
                key: main.clone(),
                expected: old.clone(),
                target: new.clone(),
            },
            RefUpdate {
                key: release.clone(),
                expected: old,
                target: RefTarget::absent(),
            },
        ];

        apply_with_leases(&mut current, &updates).unwrap();

        assert_eq!(current.get(&main), Some(&new));
        assert!(!current.contains_key(&release));
    }

    #[test]
    fn conflicted_new_targets_fail_closed() {
        let key = bookmark("main");
        let conflicted = RefTarget {
            removes: vec![b"old".to_vec()],
            adds: vec![b"left".to_vec(), b"right".to_vec()],
        };
        let mut current = BTreeMap::new();

        assert_eq!(
            apply_with_leases(
                &mut current,
                &[RefUpdate {
                    key: key.clone(),
                    expected: RefTarget::absent(),
                    target: conflicted,
                }]
            ),
            Err(LeaseError::ConflictedTarget { key })
        );
        assert!(current.is_empty());
    }
}
