use std::collections::BTreeMap;

use garami::RepositoryId;

use crate::{
    DescribeRepositoryRequest, DescribeRepositoryResponse, DiscoverRepositoriesRequest,
    DiscoverRepositoriesResponse, HostedRepository, RepositoryService, RepositoryServiceError,
};

/// Stores hosted repository descriptions in memory.
///
/// This implementation is intended for tests and early domain experiments. It has no persistence
/// or synchronization behavior.
#[derive(Clone, Debug, Default)]
pub struct InMemoryRepositoryService {
    repositories: BTreeMap<RepositoryId, HostedRepository>,
}

impl InMemoryRepositoryService {
    /// Creates an empty in-memory service.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates an in-memory service from repository descriptions.
    ///
    /// If the input contains the same repository identity more than once, the last description
    /// replaces earlier descriptions.
    #[must_use]
    pub fn from_repositories(repositories: impl IntoIterator<Item = HostedRepository>) -> Self {
        let mut service = Self::new();
        for repository in repositories {
            service.insert(repository);
        }
        service
    }

    /// Inserts a description and returns the previous description for that identity, if any.
    pub fn insert(&mut self, repository: HostedRepository) -> Option<HostedRepository> {
        let id = repository.reference().repository_id().clone();
        self.repositories.insert(id, repository)
    }

    /// Removes and returns the description for `repository_id`, if present.
    pub fn remove(&mut self, repository_id: &RepositoryId) -> Option<HostedRepository> {
        self.repositories.remove(repository_id)
    }
}

impl RepositoryService for InMemoryRepositoryService {
    fn discover(
        &self,
        _request: DiscoverRepositoriesRequest,
    ) -> Result<DiscoverRepositoriesResponse, RepositoryServiceError> {
        let repositories = self.repositories.values().map(HostedRepository::summary);
        Ok(DiscoverRepositoriesResponse::new(repositories))
    }

    fn describe(
        &self,
        request: DescribeRepositoryRequest,
    ) -> Result<DescribeRepositoryResponse, RepositoryServiceError> {
        let repository_id = request.repository_id();
        let repository = self
            .repositories
            .get(repository_id)
            .cloned()
            .ok_or_else(|| RepositoryServiceError::NotFound {
                repository_id: repository_id.clone(),
            })?;
        Ok(DescribeRepositoryResponse::new(repository))
    }
}

#[cfg(test)]
mod tests {
    use garami::{ChangeId, OperationId, RepositoryId, RepositoryRef};

    use super::InMemoryRepositoryService;
    use crate::{
        DescribeRepositoryRequest, DiscoverRepositoriesRequest, HostedRepository,
        RepositoryService, RepositoryServiceError,
    };

    #[test]
    fn discovery_is_ordered_by_repository_id() {
        let service = InMemoryRepositoryService::from_repositories([
            repository("zebra", "Zebra"),
            repository("ashi", "Ashi"),
        ]);

        let response = service
            .discover(DiscoverRepositoriesRequest::new())
            .expect("in-memory discovery should succeed");
        let ids: Vec<_> = response
            .repositories()
            .iter()
            .map(|repository| repository.id().as_str())
            .collect();

        assert_eq!(ids, ["ashi", "zebra"]);
    }

    #[test]
    fn description_preserves_jj_native_state() {
        let service =
            InMemoryRepositoryService::from_repositories([repository("garami", "Garami")]);
        let id = RepositoryId::new("garami").expect("valid repository ID");

        let response = service
            .describe(DescribeRepositoryRequest::new(id))
            .expect("known repository should be described");

        assert_eq!(
            response.repository().reference().operation_id().as_str(),
            "op-1"
        );
        assert_eq!(response.repository().head_changes()[0].as_str(), "change-1");
    }

    #[test]
    fn unknown_repository_returns_requested_identity() {
        let service = InMemoryRepositoryService::new();
        let id = RepositoryId::new("missing").expect("valid repository ID");

        let error = service
            .describe(DescribeRepositoryRequest::new(id.clone()))
            .expect_err("unknown repository should fail");

        assert_eq!(
            error,
            RepositoryServiceError::NotFound { repository_id: id }
        );
    }

    fn repository(id: &str, name: &str) -> HostedRepository {
        let id = RepositoryId::new(id).expect("valid repository ID");
        let reference =
            RepositoryRef::new(id, OperationId::new("op-1").expect("valid operation ID"));
        HostedRepository::new(reference, name)
            .with_head_changes([ChangeId::new("change-1").expect("valid change ID")])
    }
}
