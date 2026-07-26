use crate::{OperationId, RepositoryId};

/// Refers to a repository at a specific point in its operation history.
///
/// The reference intentionally does not identify a Git commit or storage location. A host can use
/// it to name the Jujutsu operation that determines the repository view being described.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct RepositoryRef {
    repository_id: RepositoryId,
    operation_id: OperationId,
}

impl RepositoryRef {
    /// Creates a reference to `repository_id` at `operation_id`.
    #[must_use]
    pub fn new(repository_id: RepositoryId, operation_id: OperationId) -> Self {
        Self {
            repository_id,
            operation_id,
        }
    }

    /// Returns the hosted repository identity.
    #[must_use]
    pub fn repository_id(&self) -> &RepositoryId {
        &self.repository_id
    }

    /// Returns the operation that determines this repository view.
    #[must_use]
    pub fn operation_id(&self) -> &OperationId {
        &self.operation_id
    }

    /// Separates the reference into its repository and operation identities.
    #[must_use]
    pub fn into_parts(self) -> (RepositoryId, OperationId) {
        (self.repository_id, self.operation_id)
    }
}

#[cfg(test)]
mod tests {
    use super::RepositoryRef;
    use crate::{OperationId, RepositoryId};

    #[test]
    fn reference_keeps_repository_and_operation_distinct() {
        let reference = RepositoryRef::new(
            RepositoryId::new("garami").expect("valid repository ID"),
            OperationId::new("op-1").expect("valid operation ID"),
        );

        assert_eq!(reference.repository_id().as_str(), "garami");
        assert_eq!(reference.operation_id().as_str(), "op-1");
    }
}
