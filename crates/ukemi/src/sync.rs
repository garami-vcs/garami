//! High-level synchronization between Ashi and a local Ukemi backend.
//!
//! Fetches stage one non-interleaved object in an anonymous temporary file before asking
//! [`UkemiBackend`] to verify and publish it. Pushes expose only objects Ashi explicitly requests
//! through the transport's missing-object negotiation.

use std::sync::Arc;

use garami::ObjectId;
use garami::protocol::v1;
use thiserror::Error;
use tokio::io::{AsyncSeekExt as _, AsyncWriteExt as _, SeekFrom};
use tokio::sync::Mutex;

use crate::UkemiBackend;
use crate::transport::{AshiClient, FetchChunk, TransferLimits, TransportError};

/// Fetches Ashi's selected object closure into a local Ukemi backend.
///
/// Each object is staged on disk and installed only after its final chunk arrives.
/// [`UkemiBackend::install_object`] verifies the semantic object ID before publishing the object.
/// Reference reconciliation remains the caller's responsibility and should happen through
/// Jujutsu's normal local transaction after this function succeeds.
///
/// # Errors
///
/// Returns [`TransportError`] when Ashi violates the protocol, a negotiated limit is exceeded, or
/// the local backend cannot stage, verify, or publish an object.
pub async fn fetch_into_backend(
    client: &mut AshiClient,
    backend: Arc<UkemiBackend>,
    start: v1::FetchStart,
    limits: TransferLimits,
) -> Result<v1::FetchComplete, TransportError> {
    let staging = Arc::new(Mutex::new(ObjectStaging::default()));

    client
        .fetch(start, limits, move |chunk| {
            let backend = Arc::clone(&backend);
            let staging = Arc::clone(&staging);
            async move {
                let completed = {
                    let mut staging = staging.lock().await;
                    staging.accept(chunk).await?
                };
                if let Some((object_id, mut file)) = completed {
                    tokio::task::spawn_blocking(move || {
                        backend.install_object(object_id, &mut file)
                    })
                    .await
                    .map_err(StagingError::InstallTask)??;
                }
                Ok::<(), StagingError>(())
            }
        })
        .await
}

/// Pushes local backend objects requested by Ashi.
///
/// `start` carries the explicit repository, idempotency, lease, and reference-update inputs.
/// `bearer_token` is attached only to this push RPC. The transport enforces `limits` and opens an
/// object only after Ashi requests its typed semantic ID.
///
/// # Errors
///
/// Returns [`TransportError`] when authentication metadata, protocol exchange, negotiated limits,
/// or opening and reading a local object fails.
pub async fn push_from_backend(
    client: &mut AshiClient,
    backend: Arc<UkemiBackend>,
    start: v1::PushStart,
    bearer_token: &str,
    limits: TransferLimits,
) -> Result<v1::PushComplete, TransportError> {
    client
        .push(start, bearer_token, limits, move |object_id| {
            let backend = Arc::clone(&backend);
            async move {
                let file = backend.open_object(object_id)?;
                Ok::<_, garami::StorageError>(tokio::fs::File::from_std(file))
            }
        })
        .await
}

#[derive(Debug, Default)]
struct ObjectStaging {
    current: Option<StagedObject>,
}

impl ObjectStaging {
    async fn accept(
        &mut self,
        chunk: FetchChunk,
    ) -> Result<Option<(ObjectId, std::fs::File)>, StagingError> {
        self.start_if_needed(chunk.object_id, chunk.offset)?;
        let staged = self
            .current
            .as_mut()
            .expect("staging exists after start_if_needed");
        if staged.object_id != chunk.object_id {
            return Err(StagingError::InterleavedObjects);
        }
        if staged.next_offset != chunk.offset {
            return Err(StagingError::InvalidOffset {
                expected: staged.next_offset,
                actual: chunk.offset,
            });
        }

        staged.file.write_all(&chunk.data).await?;
        staged.next_offset += chunk.data.len() as u64;
        if !chunk.end {
            return Ok(None);
        }

        let mut completed = self
            .current
            .take()
            .expect("completed object exists after writing its final chunk");
        completed.file.flush().await?;
        completed.file.seek(SeekFrom::Start(0)).await?;
        let file = completed.file.into_std().await;
        Ok(Some((completed.object_id, file)))
    }

    fn start_if_needed(&mut self, object_id: ObjectId, offset: u64) -> Result<(), StagingError> {
        if self.current.is_some() {
            return Ok(());
        }
        if offset != 0 {
            return Err(StagingError::InvalidOffset {
                expected: 0,
                actual: offset,
            });
        }
        let file = tempfile::tempfile()?;
        self.current = Some(StagedObject {
            object_id,
            next_offset: 0,
            file: tokio::fs::File::from_std(file),
        });
        Ok(())
    }
}

#[derive(Debug)]
struct StagedObject {
    object_id: ObjectId,
    next_offset: u64,
    file: tokio::fs::File,
}

#[derive(Debug, Error)]
enum StagingError {
    #[error("fetch interleaved two object bodies")]
    InterleavedObjects,
    #[error("fetch object chunk offset is {actual}; expected {expected}")]
    InvalidOffset { expected: u64, actual: u64 },
    #[error("failed to stage a fetched object: {0}")]
    Io(#[from] std::io::Error),
    #[error("fetched object installation task failed: {0}")]
    InstallTask(#[source] tokio::task::JoinError),
    #[error("fetched object failed semantic verification or publication: {0}")]
    Storage(#[from] garami::StorageError),
}

#[cfg(test)]
mod tests {
    use std::io::Read as _;

    use futures::executor::block_on;
    use jj_lib::backend::Backend as _;
    use jj_lib::object_id::ObjectId as _;
    use jj_lib::repo_path::RepoPath;

    use super::*;

    #[tokio::test]
    async fn stages_and_installs_a_complete_object() {
        let source_directory = tempfile::tempdir().unwrap();
        let source = UkemiBackend::init(source_directory.path()).unwrap();
        let mut contents = futures::io::Cursor::new(b"fetched contents".to_vec());
        let file_id = source
            .write_file(RepoPath::root(), &mut contents)
            .await
            .unwrap();
        let file_id = garami::FileId::from_bytes(file_id.as_bytes()).unwrap();
        let object_id = ObjectId::File(file_id);
        let mut source_bytes = source.open_object(object_id).unwrap();
        let mut encoded = Vec::new();
        source_bytes.read_to_end(&mut encoded).unwrap();

        let destination_directory = tempfile::tempdir().unwrap();
        let destination = UkemiBackend::init(destination_directory.path()).unwrap();
        let mut staging = ObjectStaging::default();
        let split = encoded.len() / 2;
        let first = FetchChunk {
            object_id,
            offset: 0,
            data: encoded[..split].to_vec(),
            end: false,
        };
        assert!(staging.accept(first).await.unwrap().is_none());
        let second = FetchChunk {
            object_id,
            offset: split as u64,
            data: encoded[split..].to_vec(),
            end: true,
        };
        let (completed_id, mut staged_file) = staging.accept(second).await.unwrap().unwrap();
        destination
            .install_object(completed_id, &mut staged_file)
            .unwrap();

        let mut installed = destination.open_object(object_id).unwrap();
        let mut actual = Vec::new();
        installed.read_to_end(&mut actual).unwrap();
        assert_eq!(actual, encoded);
    }

    #[test]
    fn rejects_a_nonzero_initial_offset() {
        let object_id = ObjectId::File(garami::FileId::from_digest([7; 64]));
        let chunk = FetchChunk {
            object_id,
            offset: 1,
            data: vec![1],
            end: true,
        };
        let error = block_on(ObjectStaging::default().accept(chunk)).unwrap_err();
        assert!(matches!(
            error,
            StagingError::InvalidOffset {
                expected: 0,
                actual: 1
            }
        ));
    }
}
