//! Client-side repository abstractions for Ukemi.
//!
//! Ukemi is the Garami component intended to connect a local Jujutsu repository directly to an
//! Ashi server. The future connection will use a jj-native repository protocol rather than Git
//! transport, Tangled, or `ATProto`.
//!
//! This crate does not implement that protocol yet. It currently provides a small value for
//! recording repository state observed from Ashi without prescribing serialization, networking, or
//! reconciliation behavior.
//!
//! ```
//! use garami::{ChangeId, OperationId, RepositoryId, RepositoryRef};
//! use ukemi::RemoteRepositoryState;
//!
//! let reference = RepositoryRef::new(
//!     RepositoryId::new("garami")?,
//!     OperationId::new("operation-42")?,
//! );
//! let state = RemoteRepositoryState::new(reference)
//!     .with_changes([ChangeId::new("change-1")?]);
//!
//! assert_eq!(state.changes()[0].as_str(), "change-1");
//! # Ok::<(), garami::InvalidIdentifier>(())
//! ```

use garami::{ChangeId, RepositoryRef};

/// Records repository state observed by Ukemi from an Ashi server.
///
/// The value keeps the Jujutsu operation and visible change identities together on the client
/// side. It is not a wire format, synchronization request, or reconciliation algorithm.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RemoteRepositoryState {
    reference: RepositoryRef,
    changes: Vec<ChangeId>,
}

impl RemoteRepositoryState {
    /// Creates observed state with no recorded changes.
    #[must_use]
    pub fn new(reference: RepositoryRef) -> Self {
        Self {
            reference,
            changes: Vec::new(),
        }
    }

    /// Sets the changes visible at the observed operation.
    #[must_use]
    pub fn with_changes(mut self, changes: impl IntoIterator<Item = ChangeId>) -> Self {
        self.changes = changes.into_iter().collect();
        self
    }

    /// Returns the repository and operation identities for the observed state.
    #[must_use]
    pub fn reference(&self) -> &RepositoryRef {
        &self.reference
    }

    /// Returns the changes visible at the observed operation.
    #[must_use]
    pub fn changes(&self) -> &[ChangeId] {
        &self.changes
    }

    /// Separates the state into its repository reference and visible changes.
    #[must_use]
    pub fn into_parts(self) -> (RepositoryRef, Vec<ChangeId>) {
        (self.reference, self.changes)
    }
}

#[cfg(test)]
mod tests {
    use garami::{ChangeId, OperationId, RepositoryId, RepositoryRef};

    use super::RemoteRepositoryState;

    #[test]
    fn observed_state_keeps_operation_and_changes_distinct() {
        let reference = RepositoryRef::new(
            RepositoryId::new("garami").expect("valid repository ID"),
            OperationId::new("op-1").expect("valid operation ID"),
        );
        let state = RemoteRepositoryState::new(reference)
            .with_changes([ChangeId::new("change-1").expect("valid change ID")]);

        assert_eq!(state.reference().operation_id().as_str(), "op-1");
        assert_eq!(state.changes()[0].as_str(), "change-1");
    }
}
