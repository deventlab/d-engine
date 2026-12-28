use std::io::Write;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicU32;
use std::sync::atomic::Ordering;

use bytes::Bytes;
use d_engine_proto::server::storage::SnapshotMetadata;

use crate::Result;
use crate::SnapshotError;
use crate::SnapshotPathManager;
use crate::StorageError;
use crate::snapshot::utils::atomic_file::AtomicFile;

pub(crate) struct SnapshotAssembler {
    /// `None` once a write was cut short or failed: the transfer cannot go on.
    file: Option<AtomicFile>,
    path_mgr: Arc<SnapshotPathManager>,

    expected_index: u32,
    total_size: usize,
    received_chunks: AtomicU32,
}

impl SnapshotAssembler {
    pub(crate) async fn new(path_mgr: Arc<SnapshotPathManager>) -> Result<Self> {
        let dir = path_mgr.base_dir.clone();
        let file = tokio::task::spawn_blocking(move || AtomicFile::create_in(&dir))
            .await
            .map_err(|e| StorageError::IoError(std::io::Error::other(e.to_string())))?
            .map_err(StorageError::IoError)?;
        Ok(SnapshotAssembler {
            file: Some(file),
            path_mgr,
            expected_index: 0,
            total_size: 0,
            received_chunks: AtomicU32::new(0),
        })
    }
    pub(crate) async fn write_chunk(
        &mut self,
        index: u32,
        data: Bytes,
    ) -> Result<()> {
        // Check if the block index is continuous
        if index != self.expected_index {
            return Err(SnapshotError::OperationFailed(format!(
                "Out-of-order chunk. Expected {}, got {}",
                self.expected_index, index
            ))
            .into());
        }
        let mut file = self.file.take().ok_or_else(|| {
            SnapshotError::OperationFailed(
                "an earlier write failed; the transfer cannot go on".into(),
            )
        })?;
        let len = data.len();
        let file = tokio::task::spawn_blocking(move || -> std::io::Result<AtomicFile> {
            file.file_mut().write_all(&data)?;
            Ok(file)
        })
        .await
        .map_err(|e| StorageError::IoError(std::io::Error::other(e.to_string())))?
        .map_err(StorageError::IoError)?;
        self.file = Some(file);

        self.received_chunks.fetch_add(1, Ordering::SeqCst);
        self.total_size += len;
        self.expected_index += 1;
        Ok(())
    }

    /// Syncs the received snapshot and moves it to its final path.
    pub(crate) async fn finalize(
        &mut self,
        snapshot_metadata: &SnapshotMetadata,
    ) -> Result<PathBuf> {
        let last_included = snapshot_metadata.last_included.ok_or_else(|| {
            SnapshotError::OperationFailed(
                "snapshot_metadata is empty when install new snapshot file".to_string(),
            )
        })?;
        let file = self.file.take().ok_or_else(|| {
            SnapshotError::OperationFailed(
                "an earlier write failed; the transfer cannot go on".into(),
            )
        })?;
        let final_path = self.path_mgr.final_snapshot_path(&last_included);
        let dest = final_path.clone();
        tokio::task::spawn_blocking(move || file.publish(&dest))
            .await
            .map_err(|e| StorageError::IoError(std::io::Error::other(e.to_string())))?
            .map_err(StorageError::IoError)?;
        Ok(final_path)
    }

    pub(crate) fn received_chunks(&self) -> u32 {
        self.received_chunks.load(Ordering::Acquire)
    }
}
