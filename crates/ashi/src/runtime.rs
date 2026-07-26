use std::future::Future;
use std::path::PathBuf;
use std::sync::Arc;

use garami::protocol::V1_GRPC_MESSAGE_BYTES;
use garami::protocol::v1::repository_server::RepositoryServer;
use thiserror::Error;
use tokio::sync::watch;
use tokio::task::JoinSet;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Server;
use tracing::{error, info, warn};

use crate::{
    AshiService, AuthorizationError, KnotAuthorizer, RepositoryAdmin, RepositoryData,
    RepositoryMaintenance, ServerConfig, operator_router,
};

/// Complete storage surface required by a running Ashi process.
pub trait AshiStore: RepositoryData + RepositoryAdmin + RepositoryMaintenance {}

impl<T> AshiStore for T where T: RepositoryData + RepositoryAdmin + RepositoryMaintenance {}

/// Waits for Ctrl-C or the platform termination signal used by the service manager.
///
/// Signal-handler installation failures are logged and leave the remaining signal active.
pub async fn shutdown_signal() {
    #[cfg(unix)]
    {
        let terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate());
        match terminate {
            Ok(mut terminate) => {
                tokio::select! {
                    result = tokio::signal::ctrl_c() => {
                        if let Err(source) = result {
                            error!(error = %source, "failed to listen for Ctrl-C");
                        }
                    }
                    _ = terminate.recv() => {}
                }
            }
            Err(source) => {
                warn!(error = %source, "failed to listen for SIGTERM");
                if let Err(source) = tokio::signal::ctrl_c().await {
                    error!(error = %source, "failed to listen for Ctrl-C");
                }
            }
        }
    }

    #[cfg(not(unix))]
    if let Err(source) = tokio::signal::ctrl_c().await {
        error!(error = %source, "failed to listen for Ctrl-C");
    }
}

/// Serves Ashi's data and operator planes until `shutdown` resolves.
///
/// Both listeners are bound before either begins accepting requests. Shutdown stops new work on
/// both planes and allows in-flight requests up to [`ServerConfig::drain_timeout`] to finish.
///
/// # Errors
///
/// Returns [`RuntimeError`] when a listener cannot be bound, the authorization client cannot be
/// constructed, a server fails, or graceful drain exceeds its deadline.
pub async fn serve<S, F>(
    config: ServerConfig,
    store: Arc<S>,
    shutdown: F,
) -> Result<(), RuntimeError>
where
    S: AshiStore,
    F: Future<Output = ()>,
{
    let authorizer = Arc::new(
        KnotAuthorizer::new(&config.knot_authorization_url)
            .map_err(|source| RuntimeError::Authorization { source })?,
    );
    let data_listener = tokio::net::TcpListener::bind(config.data_listen)
        .await
        .map_err(|source| RuntimeError::DataBind {
            address: config.data_listen,
            source,
        })?;
    let admin_listener =
        tokio::net::UnixListener::bind(&config.admin_socket).map_err(|source| {
            RuntimeError::AdminBind {
                path: config.admin_socket.clone(),
                source,
            }
        })?;
    let _admin_socket = AdminSocketCleanup(config.admin_socket.clone());

    let (stop_sender, stop_receiver) = watch::channel(false);
    let mut tasks = JoinSet::new();

    let service = AshiService::new(
        Arc::clone(&store),
        authorizer,
        config.service_did.clone(),
        config.limits,
    );
    let repository_service = RepositoryServer::new(service)
        .max_decoding_message_size(V1_GRPC_MESSAGE_BYTES)
        .max_encoding_message_size(V1_GRPC_MESSAGE_BYTES);
    let data_stop = stop_receiver.clone();
    tasks.spawn(async move {
        Server::builder()
            .add_service(repository_service)
            .serve_with_incoming_shutdown(
                TcpListenerStream::new(data_listener),
                wait_for_shutdown(data_stop),
            )
            .await
            .map_err(|source| RuntimeError::DataPlane { source })?;
        Ok(Plane::Data)
    });

    let admin_stop = stop_receiver;
    tasks.spawn(async move {
        axum::serve(admin_listener, operator_router(store))
            .with_graceful_shutdown(wait_for_shutdown(admin_stop))
            .await
            .map_err(|source| RuntimeError::AdminPlane { source })?;
        Ok(Plane::Admin)
    });

    info!(
        data_listen = %config.data_listen,
        admin_socket = %config.admin_socket.display(),
        "Ashi is ready"
    );

    tokio::pin!(shutdown);
    let first_result = tokio::select! {
        () = &mut shutdown => {
            info!("Ashi shutdown requested; draining in-flight requests");
            None
        }
        result = tasks.join_next() => Some(task_result(result)),
    };
    let _ = stop_sender.send(true);

    let drain = async {
        let mut first_error = match first_result {
            Some(Ok(plane)) => Some(RuntimeError::Stopped {
                plane: plane.as_str(),
            }),
            Some(Err(run_error)) => Some(run_error),
            None => None,
        };
        while let Some(result) = tasks.join_next().await {
            match task_result(Some(result)) {
                Ok(_) => {}
                Err(run_error) if first_error.is_none() => first_error = Some(run_error),
                Err(run_error) => {
                    warn!(error = %run_error, "additional Ashi plane failure during drain");
                }
            }
        }
        first_error
    };

    let Ok(first_error) = tokio::time::timeout(config.drain_timeout, drain).await else {
        tasks.abort_all();
        error!(
            timeout_seconds = config.drain_timeout.as_secs(),
            "Ashi graceful drain timed out"
        );
        return Err(RuntimeError::DrainTimeout {
            timeout: config.drain_timeout,
        });
    };
    if let Some(run_error) = first_error {
        return Err(run_error);
    }

    info!("Ashi stopped cleanly");
    Ok(())
}

async fn wait_for_shutdown(mut receiver: watch::Receiver<bool>) {
    if *receiver.borrow() {
        return;
    }
    while receiver.changed().await.is_ok() {
        if *receiver.borrow() {
            return;
        }
    }
}

fn task_result(
    result: Option<Result<Result<Plane, RuntimeError>, tokio::task::JoinError>>,
) -> Result<Plane, RuntimeError> {
    let result = result.ok_or(RuntimeError::TaskSetEmpty)?;
    result.map_err(|source| RuntimeError::Task {
        message: source.to_string(),
    })?
}

#[derive(Clone, Copy, Debug)]
enum Plane {
    Data,
    Admin,
}

impl Plane {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Data => "data",
            Self::Admin => "admin",
        }
    }
}

struct AdminSocketCleanup(PathBuf);

impl Drop for AdminSocketCleanup {
    fn drop(&mut self) {
        if let Err(source) = std::fs::remove_file(&self.0) {
            if source.kind() != std::io::ErrorKind::NotFound {
                warn!(
                    path = %self.0.display(),
                    error = %source,
                    "failed to remove Ashi admin socket"
                );
            }
        }
    }
}

/// A fatal Ashi process runtime failure.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum RuntimeError {
    /// The Knot authorization client could not be constructed safely.
    #[error("cannot configure Knot authorization: {source}")]
    Authorization {
        /// Endpoint validation failure.
        #[source]
        source: AuthorizationError,
    },
    /// The public data listener could not be bound.
    #[error("cannot bind Ashi data listener {address}: {source}")]
    DataBind {
        /// Configured listener address.
        address: std::net::SocketAddr,
        /// Operating-system error.
        #[source]
        source: std::io::Error,
    },
    /// The local administration socket could not be bound.
    #[error("cannot bind Ashi admin socket {}: {source}", path.display())]
    AdminBind {
        /// Configured Unix socket path.
        path: PathBuf,
        /// Operating-system error.
        #[source]
        source: std::io::Error,
    },
    /// The gRPC data plane failed.
    #[error("Ashi data plane failed: {source}")]
    DataPlane {
        /// Tonic transport failure.
        #[source]
        source: tonic::transport::Error,
    },
    /// The administration plane failed.
    #[error("Ashi administration plane failed: {source}")]
    AdminPlane {
        /// Axum server failure.
        #[source]
        source: std::io::Error,
    },
    /// A server task panicked or was cancelled.
    #[error("Ashi server task failed: {message}")]
    Task {
        /// Join failure detail.
        message: String,
    },
    /// No server task remained while the runtime was active.
    #[error("Ashi server task set ended unexpectedly")]
    TaskSetEmpty,
    /// One plane stopped without a process shutdown request.
    #[error("Ashi {plane} plane stopped unexpectedly")]
    Stopped {
        /// Plane which returned early.
        plane: &'static str,
    },
    /// In-flight requests did not finish before the configured deadline.
    #[error(
        "Ashi did not drain in-flight requests within {} seconds",
        timeout.as_secs()
    )]
    DrainTimeout {
        /// Configured graceful-drain deadline.
        timeout: std::time::Duration,
    },
}

#[cfg(test)]
mod tests {
    use std::path::Path;
    use std::time::Duration;

    use async_trait::async_trait;
    use bytes::Bytes;
    use garami::protocol::v1::ObjectId;

    use super::*;
    use crate::{
        AdminError, FetchPlan, MaintenanceReport, ObjectSlice, PushPreparation, PushProposal,
        PushResult, RefSelector, RepositoryAdvertisement, RepositoryDescription, RepositoryError,
        RepositoryLimits,
    };

    #[tokio::test]
    async fn immediate_shutdown_drains_both_bound_planes() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let config = test_config(directory.path().join("admin.sock"));

        serve(config.clone(), Arc::new(TestStore), async {})
            .await
            .expect("immediate shutdown should be clean");

        assert!(!config.admin_socket.exists());
    }

    #[tokio::test]
    async fn existing_admin_socket_path_fails_without_removing_it() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let admin_socket = directory.path().join("admin.sock");
        std::fs::write(&admin_socket, b"occupied").expect("create occupied path");
        let config = test_config(admin_socket.clone());

        let error = serve(config, Arc::new(TestStore), async {})
            .await
            .expect_err("occupied admin socket must fail closed");

        assert!(matches!(error, RuntimeError::AdminBind { .. }));
        assert!(admin_socket.exists());
    }

    fn test_config(admin_socket: PathBuf) -> ServerConfig {
        ServerConfig {
            data_listen: "127.0.0.1:0".parse().expect("test address"),
            admin_socket,
            repository_root: PathBuf::from("/tmp/ashi-test-repositories"),
            knot_authorization_url: "http://127.0.0.1:5444/ashi/authorize".to_owned(),
            service_did: "did:web:knot.example".to_owned(),
            limits: RepositoryLimits::default(),
            drain_timeout: Duration::from_secs(1),
            gc_grace: Duration::from_secs(60),
        }
    }

    #[derive(Debug)]
    struct TestStore;

    #[async_trait]
    impl RepositoryData for TestStore {
        async fn advertise(
            &self,
            repository_id: &str,
        ) -> Result<RepositoryAdvertisement, RepositoryError> {
            Err(not_found(repository_id))
        }

        async fn fetch(
            &self,
            repository_id: &str,
            _expected_state_id: &[u8],
            _selected_refs: &[RefSelector],
            _known_roots: &[ObjectId],
        ) -> Result<FetchPlan, RepositoryError> {
            Err(not_found(repository_id))
        }

        async fn read_fetch_object(
            &self,
            repository_id: &str,
            _plan: &FetchPlan,
            _object_id: &ObjectId,
            _offset: u64,
            _maximum_bytes: usize,
        ) -> Result<ObjectSlice, RepositoryError> {
            Err(not_found(repository_id))
        }

        async fn finish_fetch(&self, _repository_id: &str, _plan: &FetchPlan) {}

        async fn begin_push(
            &self,
            _actor_did: &str,
            proposal: &PushProposal,
        ) -> Result<PushPreparation, RepositoryError> {
            Err(not_found(&proposal.repository_id))
        }

        async fn stage_object_chunk(
            &self,
            repository_id: &str,
            _request_id: &[u8],
            _object_id: &ObjectId,
            _offset: u64,
            _data: Bytes,
            _end: bool,
        ) -> Result<(), RepositoryError> {
            Err(not_found(repository_id))
        }

        async fn finish_staged_object(
            &self,
            repository_id: &str,
            _request_id: &[u8],
            _object_id: &ObjectId,
        ) -> Result<PushPreparation, RepositoryError> {
            Err(not_found(repository_id))
        }

        async fn abort_push(
            &self,
            _repository_id: &str,
            _request_id: &[u8],
        ) -> Result<(), RepositoryError> {
            Ok(())
        }

        async fn finish_push(
            &self,
            _actor_did: &str,
            proposal: PushProposal,
        ) -> Result<PushResult, RepositoryError> {
            Err(not_found(&proposal.repository_id))
        }
    }

    #[async_trait]
    impl RepositoryAdmin for TestStore {
        async fn ready(&self) -> Result<(), AdminError> {
            Ok(())
        }

        async fn create(
            &self,
            repository_id: &str,
            _default_bookmark: &str,
        ) -> Result<RepositoryDescription, AdminError> {
            Err(admin_not_found(repository_id))
        }

        async fn inspect(&self, repository_id: &str) -> Result<RepositoryDescription, AdminError> {
            Err(admin_not_found(repository_id))
        }

        async fn set_default_bookmark(
            &self,
            repository_id: &str,
            _default_bookmark: &str,
        ) -> Result<RepositoryDescription, AdminError> {
            Err(admin_not_found(repository_id))
        }

        async fn quarantine(&self, repository_id: &str) -> Result<(), AdminError> {
            Err(admin_not_found(repository_id))
        }

        async fn restore(&self, repository_id: &str) -> Result<RepositoryDescription, AdminError> {
            Err(admin_not_found(repository_id))
        }
    }

    #[async_trait]
    impl RepositoryMaintenance for TestStore {
        async fn fsck(&self, _repository_id: &str) -> Result<MaintenanceReport, AdminError> {
            Ok(MaintenanceReport {
                inspected_objects: 0,
                changed_objects: 0,
            })
        }

        async fn gc(&self, _repository_id: &str) -> Result<MaintenanceReport, AdminError> {
            Ok(MaintenanceReport {
                inspected_objects: 0,
                changed_objects: 0,
            })
        }

        async fn backup(
            &self,
            _repository_id: &str,
            _destination: &Path,
        ) -> Result<(), AdminError> {
            Ok(())
        }

        async fn restore_backup(
            &self,
            _source: &Path,
            _repository_id: &str,
        ) -> Result<(), AdminError> {
            Ok(())
        }
    }

    fn not_found(repository_id: &str) -> RepositoryError {
        RepositoryError::NotFound {
            repository_id: repository_id.to_owned(),
        }
    }

    fn admin_not_found(repository_id: &str) -> AdminError {
        AdminError::NotFound {
            repository_id: repository_id.to_owned(),
        }
    }
}
