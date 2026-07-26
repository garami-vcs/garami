use std::error::Error;
use std::fmt;

use garami::RepositoryId;

use crate::{
    DescribeRepositoryRequest, DescribeRepositoryResponse, DiscoverRepositoriesRequest,
    DiscoverRepositoriesResponse,
};

/// Provides repository discovery and description operations.
///
/// This synchronous interface captures the current domain boundary only. Implementations can adapt
/// it to storage or transport experiments without those concerns becoming part of the model.
pub trait RepositoryService {
    /// Discovers repositories known to the service.
    ///
    /// # Errors
    ///
    /// Returns [`RepositoryServiceError`] when the implementation cannot complete discovery.
    fn discover(
        &self,
        request: DiscoverRepositoriesRequest,
    ) -> Result<DiscoverRepositoriesResponse, RepositoryServiceError>;

    /// Describes one hosted repository.
    ///
    /// # Errors
    ///
    /// Returns [`RepositoryServiceError::NotFound`] when the requested repository is unknown, or
    /// another service error when the implementation cannot complete the request.
    fn describe(
        &self,
        request: DescribeRepositoryRequest,
    ) -> Result<DescribeRepositoryResponse, RepositoryServiceError>;
}

/// Reports a repository service failure.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum RepositoryServiceError {
    /// The requested repository is not known to the service.
    NotFound {
        /// The requested repository identity.
        repository_id: RepositoryId,
    },
}

impl fmt::Display for RepositoryServiceError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotFound { repository_id } => {
                write!(formatter, "repository {repository_id} was not found")
            }
        }
    }
}

impl Error for RepositoryServiceError {}
