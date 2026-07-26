use std::path::{Path, PathBuf};

use reqwest::StatusCode;
use serde::Serialize;
use thiserror::Error;

use crate::MaintenanceReport;

/// Client for Ashi's local Unix-socket operator API.
#[derive(Clone, Debug)]
pub struct OperatorClient {
    client: reqwest::Client,
}

impl OperatorClient {
    /// Connects an operator client to `socket_path`.
    ///
    /// # Errors
    ///
    /// Returns [`OperatorError`] when the HTTP client cannot be constructed.
    #[cfg(unix)]
    pub fn new(socket_path: impl Into<PathBuf>) -> Result<Self, OperatorError> {
        let client = reqwest::Client::builder()
            .unix_socket(socket_path.into())
            .build()
            .map_err(|source| OperatorError::Client {
                message: source.to_string(),
            })?;
        Ok(Self { client })
    }

    /// Rejects operator-client construction on platforms without Unix sockets.
    ///
    /// # Errors
    ///
    /// Always returns [`OperatorError::UnsupportedPlatform`].
    #[cfg(not(unix))]
    pub fn new(_socket_path: impl Into<PathBuf>) -> Result<Self, OperatorError> {
        Err(OperatorError::UnsupportedPlatform)
    }

    /// Runs repository integrity verification.
    ///
    /// # Errors
    ///
    /// Returns [`OperatorError`] when Ashi cannot be reached or rejects the operation.
    pub async fn fsck(&self, repository_id: &str) -> Result<MaintenanceReport, OperatorError> {
        self.report(repository_id, "fsck").await
    }

    /// Runs reachability garbage collection.
    ///
    /// # Errors
    ///
    /// Returns [`OperatorError`] when Ashi cannot be reached or rejects the operation.
    pub async fn gc(&self, repository_id: &str) -> Result<MaintenanceReport, OperatorError> {
        self.report(repository_id, "gc").await
    }

    /// Writes a provider-neutral backup archive.
    ///
    /// # Errors
    ///
    /// Returns [`OperatorError`] when Ashi cannot be reached or rejects the operation.
    pub async fn backup(
        &self,
        repository_id: &str,
        destination: &Path,
    ) -> Result<(), OperatorError> {
        let path = repository_path(repository_id, "backup")?;
        self.send_empty(self.client.post(path).json(&BackupRequest { destination }))
            .await
    }

    /// Restores a provider-neutral archive as `repository_id`.
    ///
    /// # Errors
    ///
    /// Returns [`OperatorError`] when Ashi cannot be reached or rejects the operation.
    pub async fn restore(&self, source: &Path, repository_id: &str) -> Result<(), OperatorError> {
        validate_repository_id(repository_id)?;
        self.send_empty(
            self.client
                .post("http://ashi/v1/restores")
                .json(&RestoreRequest {
                    source,
                    repository_id,
                }),
        )
        .await
    }

    async fn report(
        &self,
        repository_id: &str,
        operation: &str,
    ) -> Result<MaintenanceReport, OperatorError> {
        let response = self
            .client
            .post(repository_path(repository_id, operation)?)
            .send()
            .await
            .map_err(|source| unavailable(&source))?;
        let response = checked_response(response).await?;
        response
            .json()
            .await
            .map_err(|source| OperatorError::InvalidResponse {
                message: source.to_string(),
            })
    }

    async fn send_empty(&self, request: reqwest::RequestBuilder) -> Result<(), OperatorError> {
        let response = request
            .send()
            .await
            .map_err(|source| unavailable(&source))?;
        checked_response(response).await?;
        Ok(())
    }
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct BackupRequest<'a> {
    destination: &'a Path,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct RestoreRequest<'a> {
    source: &'a Path,
    repository_id: &'a str,
}

fn repository_path(repository_id: &str, operation: &str) -> Result<String, OperatorError> {
    validate_repository_id(repository_id)?;
    Ok(format!(
        "http://ashi/v1/repositories/{repository_id}/{operation}"
    ))
}

fn validate_repository_id(repository_id: &str) -> Result<(), OperatorError> {
    if repository_id.starts_with("did:") && !repository_id.contains('/') {
        return Ok(());
    }
    Err(OperatorError::InvalidRepositoryId)
}

async fn checked_response(response: reqwest::Response) -> Result<reqwest::Response, OperatorError> {
    let status = response.status();
    if status.is_success() {
        return Ok(response);
    }
    let message = response
        .text()
        .await
        .unwrap_or_else(|_| "operator request failed without a response body".to_owned());
    Err(OperatorError::Rejected { status, message })
}

fn unavailable(source: &reqwest::Error) -> OperatorError {
    OperatorError::Unavailable {
        message: source.to_string(),
    }
}

/// A local operator request failure.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum OperatorError {
    /// Ashi's local administration transport is unavailable on this platform.
    #[error("Ashi operator commands require Unix-socket support")]
    UnsupportedPlatform,
    /// The operator HTTP client could not be constructed.
    #[error("cannot construct Ashi operator client: {message}")]
    Client {
        /// Client construction detail.
        message: String,
    },
    /// The repository identity was not safe to place in an API path.
    #[error("repository ID must be a DID without path separators")]
    InvalidRepositoryId,
    /// The local Ashi process could not be reached.
    #[error("Ashi operator API is unavailable: {message}")]
    Unavailable {
        /// Safe connection detail.
        message: String,
    },
    /// Ashi rejected the operator operation.
    #[error("Ashi rejected the operator request with {status}: {message}")]
    Rejected {
        /// HTTP status returned by Ashi.
        status: StatusCode,
        /// Machine-readable problem response or fallback text.
        message: String,
    },
    /// Ashi returned a malformed success response.
    #[error("Ashi returned an invalid operator response: {message}")]
    InvalidResponse {
        /// Response decoding detail.
        message: String,
    },
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn repository_paths_reject_path_injection() {
        let error = repository_path("did:plc:repo/fsck", "gc")
            .expect_err("repository path segments must be validated");

        assert!(matches!(error, OperatorError::InvalidRepositoryId));
    }
}
