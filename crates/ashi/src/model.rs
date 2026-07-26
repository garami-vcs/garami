use garami::{ChangeId, RepositoryId, RepositoryRef};

/// Requests the repositories currently known to a service.
///
/// The request has no filters yet. Keeping it as a type leaves room for the experiment to add
/// discovery criteria without coupling callers to transport details.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
#[non_exhaustive]
pub struct DiscoverRepositoriesRequest {}

impl DiscoverRepositoriesRequest {
    /// Creates an unfiltered discovery request.
    #[must_use]
    pub fn new() -> Self {
        Self {}
    }
}

/// Contains the repositories discovered by a service.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DiscoverRepositoriesResponse {
    repositories: Vec<RepositorySummary>,
}

impl DiscoverRepositoriesResponse {
    /// Creates a response from repository summaries.
    #[must_use]
    pub fn new(repositories: impl IntoIterator<Item = RepositorySummary>) -> Self {
        Self {
            repositories: repositories.into_iter().collect(),
        }
    }

    /// Returns repository summaries in service-defined order.
    #[must_use]
    pub fn repositories(&self) -> &[RepositorySummary] {
        &self.repositories
    }

    /// Consumes the response and returns its repository summaries.
    #[must_use]
    pub fn into_repositories(self) -> Vec<RepositorySummary> {
        self.repositories
    }
}

/// Summarizes a hosted repository for discovery results.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RepositorySummary {
    id: RepositoryId,
    name: String,
}

impl RepositorySummary {
    /// Creates a repository summary.
    #[must_use]
    pub fn new(id: RepositoryId, name: impl Into<String>) -> Self {
        Self {
            id,
            name: name.into(),
        }
    }

    /// Returns the hosted repository identity.
    #[must_use]
    pub fn id(&self) -> &RepositoryId {
        &self.id
    }

    /// Returns the human-readable repository name.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }
}

/// Requests the current description of one hosted repository.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DescribeRepositoryRequest {
    repository_id: RepositoryId,
}

impl DescribeRepositoryRequest {
    /// Creates a request for `repository_id`.
    #[must_use]
    pub fn new(repository_id: RepositoryId) -> Self {
        Self { repository_id }
    }

    /// Returns the requested repository identity.
    #[must_use]
    pub fn repository_id(&self) -> &RepositoryId {
        &self.repository_id
    }
}

/// Contains the current description of a hosted repository.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DescribeRepositoryResponse {
    repository: HostedRepository,
}

impl DescribeRepositoryResponse {
    /// Creates a response for a hosted repository.
    #[must_use]
    pub fn new(repository: HostedRepository) -> Self {
        Self { repository }
    }

    /// Returns the hosted repository description.
    #[must_use]
    pub fn repository(&self) -> &HostedRepository {
        &self.repository
    }

    /// Consumes the response and returns the hosted repository description.
    #[must_use]
    pub fn into_repository(self) -> HostedRepository {
        self.repository
    }
}

/// Describes a repository at a known Jujutsu operation.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct HostedRepository {
    reference: RepositoryRef,
    name: String,
    head_changes: Vec<ChangeId>,
}

impl HostedRepository {
    /// Creates a repository description with no advertised head changes.
    #[must_use]
    pub fn new(reference: RepositoryRef, name: impl Into<String>) -> Self {
        Self {
            reference,
            name: name.into(),
            head_changes: Vec::new(),
        }
    }

    /// Sets the changes currently advertised as repository heads.
    #[must_use]
    pub fn with_head_changes(mut self, head_changes: impl IntoIterator<Item = ChangeId>) -> Self {
        self.head_changes = head_changes.into_iter().collect();
        self
    }

    /// Returns the repository and operation identities for this description.
    #[must_use]
    pub fn reference(&self) -> &RepositoryRef {
        &self.reference
    }

    /// Returns the human-readable repository name.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Returns the changes currently advertised as repository heads.
    #[must_use]
    pub fn head_changes(&self) -> &[ChangeId] {
        &self.head_changes
    }

    pub(crate) fn summary(&self) -> RepositorySummary {
        RepositorySummary::new(self.reference.repository_id().clone(), self.name.clone())
    }
}
