use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use async_trait::async_trait;
use axum::Json;
use axum::Router;
use axum::extract::{Path as AxumPath, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post, put};
use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Repository lifecycle operations controlled by Tangled Knot.
#[async_trait]
pub trait RepositoryAdmin: Send + Sync + 'static {
    /// Reports whether the repository service can accept lifecycle work.
    async fn ready(&self) -> Result<(), AdminError>;

    /// Creates an empty native repository.
    async fn create(
        &self,
        repository_id: &str,
        default_bookmark: &str,
    ) -> Result<RepositoryDescription, AdminError>;

    /// Inspects one native repository.
    async fn inspect(&self, repository_id: &str) -> Result<RepositoryDescription, AdminError>;

    /// Changes the default published bookmark.
    async fn set_default_bookmark(
        &self,
        repository_id: &str,
        default_bookmark: &str,
    ) -> Result<RepositoryDescription, AdminError>;

    /// Moves a repository into recoverable quarantine.
    async fn quarantine(&self, repository_id: &str) -> Result<(), AdminError>;

    /// Restores a quarantined repository.
    async fn restore(&self, repository_id: &str) -> Result<RepositoryDescription, AdminError>;
}

/// Operator maintenance operations provided by durable repository storage.
#[async_trait]
pub trait RepositoryMaintenance: Send + Sync + 'static {
    /// Verifies repository objects, refs, and state ancestry.
    async fn fsck(&self, repository_id: &str) -> Result<MaintenanceReport, AdminError>;

    /// Reclaims unreachable objects older than the configured grace period.
    async fn gc(&self, repository_id: &str) -> Result<MaintenanceReport, AdminError>;

    /// Writes a provider-neutral reachable-closure archive.
    async fn backup(&self, repository_id: &str, destination: &Path) -> Result<(), AdminError>;

    /// Restores a provider-neutral archive into a new repository.
    async fn restore_backup(&self, source: &Path, repository_id: &str) -> Result<(), AdminError>;
}

/// The lifecycle facts returned to Knot.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RepositoryDescription {
    /// Stable repository DID.
    pub repository_id: String,
    /// Default published bookmark.
    pub default_bookmark: String,
    /// Whether the repository is currently quarantined.
    pub quarantined: bool,
}

/// Summary of one maintenance operation.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MaintenanceReport {
    /// Number of objects inspected.
    pub inspected_objects: u64,
    /// Number of objects repaired or reclaimed.
    pub changed_objects: u64,
}

/// Creates the loopback Axum administration API.
pub fn admin_router<A>(admin: Arc<A>) -> Router
where
    A: RepositoryAdmin,
{
    Router::new()
        .route("/healthz", get(health))
        .route("/readyz", get(readiness::<A>))
        .route("/metrics", get(metrics))
        .route("/v1/repositories", post(create_repository::<A>))
        .route(
            "/v1/repositories/{repository_id}",
            get(inspect_repository::<A>).delete(quarantine_repository::<A>),
        )
        .route(
            "/v1/repositories/{repository_id}/default-bookmark",
            put(set_default_bookmark::<A>),
        )
        .route(
            "/v1/repositories/{repository_id}/restore",
            post(restore_repository::<A>),
        )
        .with_state(admin)
}

/// Creates the lifecycle API plus local operator maintenance endpoints.
pub fn operator_router<A>(admin: Arc<A>) -> Router
where
    A: RepositoryAdmin + RepositoryMaintenance,
{
    admin_router(Arc::clone(&admin)).merge(
        Router::new()
            .route(
                "/v1/repositories/{repository_id}/fsck",
                post(fsck_repository::<A>),
            )
            .route(
                "/v1/repositories/{repository_id}/gc",
                post(gc_repository::<A>),
            )
            .route(
                "/v1/repositories/{repository_id}/backup",
                post(backup_repository::<A>),
            )
            .route("/v1/restores", post(restore_backup::<A>))
            .with_state(admin),
    )
}

/// Serves the administration API on a Unix socket until `shutdown` resolves.
///
/// Any stale socket at `path` must be removed by the service manager only after it has established
/// that no Ashi process owns it.
///
/// # Errors
///
/// Returns an I/O error when the Unix socket cannot be bound or the server fails.
#[cfg(unix)]
pub async fn serve_admin_socket<A, F>(
    path: impl AsRef<Path>,
    admin: Arc<A>,
    shutdown: F,
) -> Result<(), std::io::Error>
where
    A: RepositoryAdmin,
    F: Future<Output = ()> + Send + 'static,
{
    let listener = tokio::net::UnixListener::bind(path)?;
    axum::serve(listener, admin_router(admin))
        .with_graceful_shutdown(shutdown)
        .await
}

async fn health() -> StatusCode {
    StatusCode::NO_CONTENT
}

async fn readiness<A>(State(admin): State<Arc<A>>) -> Result<StatusCode, AdminResponseError>
where
    A: RepositoryAdmin,
{
    admin.ready().await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn metrics() -> &'static str {
    "# TYPE ashi_up gauge\nashi_up 1\n"
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct CreateRepository {
    repository_id: String,
    default_bookmark: String,
}

async fn create_repository<A>(
    State(admin): State<Arc<A>>,
    Json(request): Json<CreateRepository>,
) -> Result<(StatusCode, Json<RepositoryDescription>), AdminResponseError>
where
    A: RepositoryAdmin,
{
    validate_identity(&request.repository_id)?;
    validate_bookmark(&request.default_bookmark)?;
    let repository = admin
        .create(&request.repository_id, &request.default_bookmark)
        .await?;
    Ok((StatusCode::CREATED, Json(repository)))
}

async fn inspect_repository<A>(
    State(admin): State<Arc<A>>,
    AxumPath(repository_id): AxumPath<String>,
) -> Result<Json<RepositoryDescription>, AdminResponseError>
where
    A: RepositoryAdmin,
{
    validate_identity(&repository_id)?;
    Ok(Json(admin.inspect(&repository_id).await?))
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct DefaultBookmark {
    default_bookmark: String,
}

async fn set_default_bookmark<A>(
    State(admin): State<Arc<A>>,
    AxumPath(repository_id): AxumPath<String>,
    Json(request): Json<DefaultBookmark>,
) -> Result<Json<RepositoryDescription>, AdminResponseError>
where
    A: RepositoryAdmin,
{
    validate_identity(&repository_id)?;
    validate_bookmark(&request.default_bookmark)?;
    Ok(Json(
        admin
            .set_default_bookmark(&repository_id, &request.default_bookmark)
            .await?,
    ))
}

async fn quarantine_repository<A>(
    State(admin): State<Arc<A>>,
    AxumPath(repository_id): AxumPath<String>,
) -> Result<StatusCode, AdminResponseError>
where
    A: RepositoryAdmin,
{
    validate_identity(&repository_id)?;
    admin.quarantine(&repository_id).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn restore_repository<A>(
    State(admin): State<Arc<A>>,
    AxumPath(repository_id): AxumPath<String>,
) -> Result<Json<RepositoryDescription>, AdminResponseError>
where
    A: RepositoryAdmin,
{
    validate_identity(&repository_id)?;
    Ok(Json(admin.restore(&repository_id).await?))
}

async fn fsck_repository<A>(
    State(admin): State<Arc<A>>,
    AxumPath(repository_id): AxumPath<String>,
) -> Result<Json<MaintenanceReport>, AdminResponseError>
where
    A: RepositoryMaintenance,
{
    validate_identity(&repository_id)?;
    Ok(Json(admin.fsck(&repository_id).await?))
}

async fn gc_repository<A>(
    State(admin): State<Arc<A>>,
    AxumPath(repository_id): AxumPath<String>,
) -> Result<Json<MaintenanceReport>, AdminResponseError>
where
    A: RepositoryMaintenance,
{
    validate_identity(&repository_id)?;
    Ok(Json(admin.gc(&repository_id).await?))
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct BackupRepository {
    destination: PathBuf,
}

async fn backup_repository<A>(
    State(admin): State<Arc<A>>,
    AxumPath(repository_id): AxumPath<String>,
    Json(request): Json<BackupRepository>,
) -> Result<StatusCode, AdminResponseError>
where
    A: RepositoryMaintenance,
{
    validate_identity(&repository_id)?;
    validate_operator_path(&request.destination)?;
    admin.backup(&repository_id, &request.destination).await?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct RestoreBackup {
    source: PathBuf,
    repository_id: String,
}

async fn restore_backup<A>(
    State(admin): State<Arc<A>>,
    Json(request): Json<RestoreBackup>,
) -> Result<StatusCode, AdminResponseError>
where
    A: RepositoryMaintenance,
{
    validate_identity(&request.repository_id)?;
    validate_operator_path(&request.source)?;
    admin
        .restore_backup(&request.source, &request.repository_id)
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

fn validate_identity(repository_id: &str) -> Result<(), AdminResponseError> {
    if repository_id.starts_with("did:") && !repository_id.contains('/') {
        return Ok(());
    }
    Err(AdminError::Invalid {
        message: "repositoryId must be a DID without path separators".to_owned(),
    }
    .into())
}

fn validate_operator_path(path: &Path) -> Result<(), AdminResponseError> {
    if path.is_absolute() {
        return Ok(());
    }
    Err(AdminError::Invalid {
        message: "operator archive paths must be absolute".to_owned(),
    }
    .into())
}

fn validate_bookmark(bookmark: &str) -> Result<(), AdminResponseError> {
    if !bookmark.is_empty() && !bookmark.contains(['/', '\0']) {
        return Ok(());
    }
    Err(AdminError::Invalid {
        message: "defaultBookmark is invalid".to_owned(),
    }
    .into())
}

/// A repository administration failure.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum AdminError {
    /// The requested repository does not exist.
    #[error("repository {repository_id} was not found")]
    NotFound {
        /// Stable repository DID.
        repository_id: String,
    },
    /// A repository with this identity already exists.
    #[error("repository {repository_id} already exists")]
    AlreadyExists {
        /// Stable repository DID.
        repository_id: String,
    },
    /// The lifecycle request is invalid.
    #[error("invalid lifecycle request: {message}")]
    Invalid {
        /// Actionable validation detail.
        message: String,
    },
    /// Repository storage is not ready.
    #[error("repository storage is not ready: {message}")]
    Unavailable {
        /// Safe readiness detail.
        message: String,
    },
    /// A repository operation failed.
    #[error("repository lifecycle operation failed: {message}")]
    Storage {
        /// Safe operator-facing detail.
        message: String,
    },
}

#[derive(Debug, Serialize)]
struct Problem {
    error: &'static str,
    message: String,
}

struct AdminResponseError(AdminError);

impl From<AdminError> for AdminResponseError {
    fn from(error: AdminError) -> Self {
        Self(error)
    }
}

impl IntoResponse for AdminResponseError {
    fn into_response(self) -> Response {
        let (status, error) = match self.0 {
            AdminError::NotFound { .. } => (StatusCode::NOT_FOUND, "RepositoryNotFound"),
            AdminError::AlreadyExists { .. } => (StatusCode::CONFLICT, "RepositoryExists"),
            AdminError::Invalid { .. } => (StatusCode::BAD_REQUEST, "InvalidRequest"),
            AdminError::Unavailable { .. } => (StatusCode::SERVICE_UNAVAILABLE, "Unavailable"),
            AdminError::Storage { .. } => (StatusCode::INTERNAL_SERVER_ERROR, "StorageFailure"),
        };
        let problem = Problem {
            error,
            message: self.0.to_string(),
        };
        (status, Json(problem)).into_response()
    }
}
