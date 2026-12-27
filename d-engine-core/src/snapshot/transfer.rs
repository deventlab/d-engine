use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;

use async_stream::try_stream;
use bytes::Bytes;
use d_engine_proto::common::LogId;
use d_engine_proto::server::storage::SnapshotAck;
use d_engine_proto::server::storage::SnapshotChunk;
use d_engine_proto::server::storage::SnapshotMetadata;
use d_engine_proto::server::storage::snapshot_ack::ChunkStatus;
use futures::stream::BoxStream;
use memmap2::Mmap;
use memmap2::MmapOptions;
use tokio::sync::mpsc;
use tokio::time::Instant;
use tokio::time::timeout;
use tracing::debug;
use tracing::error;
use tracing::info;
use tracing::trace;

use super::SnapshotAssembler;
use super::SnapshotContext;
use super::SnapshotPolicy;
use crate::CapturedLocalSnapshot;
use crate::NewCommitData;
use crate::PreparedSnapshot;
use crate::Result;
use crate::SnapshotConfig;
use crate::SnapshotError;
use crate::SnapshotPathManager;
use crate::StateMachine;
use crate::StorageError;
use crate::TypeConfig;
use crate::alias::SMOF;
use crate::alias::SNP;
use crate::file_io::validate_checksum;
use crate::file_io::validate_compressed_format;
use crate::scoped_timer::ScopedTimer;
use crate::snapshot::catalog::SnapshotCatalog;
use crate::snapshot::utils::archive;
use crate::snapshot::utils::archive::UnpackLimits;

/// Unified snapshot metadata with precomputed values
#[derive(Debug, Clone)]
pub struct SnapshotTransferMeta {
    pub metadata: SnapshotMetadata,
    pub total_chunks: u32,
    pub chunk_size: usize,
    #[allow(unused)]
    pub file_size: u64,
    pub file_path: PathBuf,
}

/// Snapshot files on disk: building one from a state machine export, receiving one from the
/// leader, sending one to a follower, and the record of which snapshot is current.
#[derive(Debug)]
pub(crate) struct SnapshotTransfer<T>
where
    T: TypeConfig,
{
    node_id: u32,
    state_machine: Arc<SMOF<T>>,

    snapshot_config: SnapshotConfig,
    snapshot_policy: SNP<T>,
    snapshot_in_progress: AtomicBool,

    path_mgr: Arc<SnapshotPathManager>,

    /// The snapshots this node holds, recorded by the engine itself.
    catalog: Arc<SnapshotCatalog>,
}

impl<T> SnapshotTransfer<T>
where
    T: TypeConfig,
{
    pub(crate) fn new(
        node_id: u32,
        state_machine: Arc<SMOF<T>>,
        snapshots_dir: PathBuf,
        snapshot_config: SnapshotConfig,
        snapshot_policy: SNP<T>,
    ) -> Self {
        let path_mgr = Arc::new(SnapshotPathManager::new(
            snapshots_dir,
            snapshot_config.snapshots_dir_prefix.clone(),
        ));
        Self {
            node_id,
            state_machine,
            snapshot_config,
            snapshot_policy,
            snapshot_in_progress: AtomicBool::new(false),
            catalog: Arc::new(SnapshotCatalog::open(path_mgr.clone())),
            path_mgr,
        }
    }

    pub(crate) fn path_mgr(&self) -> Arc<SnapshotPathManager> {
        self.path_mgr.clone()
    }

    pub(crate) fn catalog(&self) -> Arc<SnapshotCatalog> {
        self.catalog.clone()
    }

    pub(crate) async fn prepare_snapshot_stream(
        &self,
        first_chunk: SnapshotChunk,
        mut remaining_chunks: mpsc::Receiver<SnapshotChunk>,
        ack_tx: mpsc::Sender<SnapshotAck>,
        config: &SnapshotConfig,
    ) -> Result<PreparedSnapshot> {
        let mut assembler = SnapshotAssembler::new(self.path_mgr.clone()).await?;
        let chunk_timeout = Duration::from_secs(config.receive_chunk_timeout_in_sec);
        let mut last_received = Instant::now();

        // The caller already checked first_chunk.leader_term against its own current_term
        // (#436). (term, leader_id) here is purely an *internal* consistency
        // anchor — every later chunk must match, or the leader changed mid-transfer.
        let (term, leader_id) = (first_chunk.leader_term, first_chunk.leader_id);
        let captured_metadata = first_chunk.metadata.clone().ok_or_else(|| {
            SnapshotError::OperationFailed("Missing metadata in snapshot stream".to_string())
        })?;
        let total_chunks = first_chunk.total_chunks;

        let mut count = 0u32;
        Self::validate_and_write_chunk(&mut assembler, first_chunk, &ack_tx).await?;
        count += 1;

        loop {
            let chunk = match timeout(chunk_timeout, remaining_chunks.recv()).await {
                Ok(Some(chunk)) => {
                    debug!("receive new chunk.");
                    last_received = Instant::now();
                    chunk
                }
                Ok(None) => {
                    debug!("no more chunks available...");
                    break;
                }
                Err(_) => {
                    ack_tx
                        .send(SnapshotAck {
                            seq: 0,
                            status: ChunkStatus::Failed.into(),
                            next_requested: 0,
                        })
                        .await
                        .map_err(|e| {
                            SnapshotError::OperationFailed(format!("Failed to send ACK: {e}"))
                        })?;
                    let elapsed = last_received.elapsed();
                    return Err(SnapshotError::OperationFailed(format!(
                        "No chunk received for {} seconds",
                        elapsed.as_secs()
                    ))
                    .into());
                }
            };

            if chunk.leader_term != term || chunk.leader_id != leader_id {
                ack_tx
                    .send(SnapshotAck {
                        seq: chunk.seq,
                        status: ChunkStatus::OutOfOrder.into(),
                        next_requested: 0,
                    })
                    .await
                    .map_err(|e| {
                        SnapshotError::OperationFailed(format!("Failed to send ACK: {e}"))
                    })?;
                return Err(SnapshotError::OperationFailed(
                    "Leader changed during transfer".to_string(),
                )
                .into());
            }

            Self::validate_and_write_chunk(&mut assembler, chunk, &ack_tx).await?;

            count += 1;
            if count % config.receiver_yield_every_n_chunks as u32 == 0 {
                debug!(%count, %config.receiver_yield_every_n_chunks, "yield_now");
                tokio::task::yield_now().await;
            }
        }

        debug!(%total_chunks, "expected total chunks");
        if assembler.received_chunks() != total_chunks {
            ack_tx
                .send(SnapshotAck {
                    seq: assembler.received_chunks(),
                    status: ChunkStatus::Failed.into(),
                    next_requested: 0,
                })
                .await
                .map_err(|e| SnapshotError::OperationFailed(format!("Failed to send ACK: {e}")))?;
            return Err(SnapshotError::OperationFailed(format!(
                "Received chunks({}) != total({})",
                assembler.received_chunks(),
                total_chunks
            ))
            .into());
        }

        let snapshot_path = assembler.finalize(&captured_metadata).await?;

        let temp_dir = tempfile::tempdir()?;
        let limits = UnpackLimits {
            max_total_bytes: config.max_unpack_total_bytes,
            max_file_bytes: config.max_unpack_file_bytes,
            max_entries: config.max_unpack_entries,
        };
        self.decompress_to_directory(&snapshot_path, temp_dir.path(), limits).await?;

        Ok(PreparedSnapshot {
            metadata: captured_metadata,
            temp_dir,
        })
    }

    pub(crate) fn should_snapshot(
        &self,
        new_commit_data: NewCommitData,
    ) -> bool {
        let _timer = ScopedTimer::new("should_snapshot");

        if self.snapshot_in_progress.load(Ordering::Relaxed) {
            trace!("Snapshot already in progress");
            return false;
        }

        let last_applied = self.state_machine.last_applied();
        let last_snapshot_metadata = self.catalog.latest();

        let last_included = last_snapshot_metadata
            .and_then(|meta| meta.last_included)
            .unwrap_or(LogId { index: 0, term: 0 });

        self.snapshot_policy.should_trigger(&SnapshotContext {
            role: new_commit_data.role,
            last_included,
            last_applied,
            current_term: new_commit_data.current_term,
        })
    }

    pub(crate) fn try_begin_local_snapshot_capture(&self) -> Result<()> {
        self.snapshot_in_progress
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Relaxed)
            .map_err(|_| {
                SnapshotError::OperationFailed("Snapshot already in progress".to_string())
            })?;
        Ok(())
    }

    pub(crate) fn end_local_snapshot_capture(&self) {
        self.snapshot_in_progress.store(false, Ordering::SeqCst);
    }

    pub(crate) async fn build_local_snapshot(
        &self,
        captured: CapturedLocalSnapshot,
    ) -> Result<(SnapshotMetadata, PathBuf)> {
        let CapturedLocalSnapshot { metadata, temp_dir } = captured;
        let last_included = metadata.last_included.ok_or_else(|| {
            SnapshotError::OperationFailed("captured snapshot has no last_included".to_string())
        })?;

        debug!(
            ?temp_dir,
            ?last_included,
            "build_local_snapshot: compressing"
        );
        let final_path = self.path_mgr.final_snapshot_path(&last_included);
        if let Err(e) = self.compress_directory(temp_dir.path(), &final_path).await {
            let _ = temp_dir.remove().await;
            return Err(e);
        }

        temp_dir.remove().await?;

        // Publish metadata only after the archive is durably built (#436). A crash before
        // this point leaves the old record on disk, so the leader re-sends the snapshot
        // instead of advertising one whose archive is missing.
        self.catalog.publish(&metadata).await?;

        debug!(%self.snapshot_config.cleanup_retain_count, "build_local_snapshot: cleanup old versions");
        if let Err(e) = self.cleanup_snapshot(self.snapshot_config.cleanup_retain_count).await {
            error!(%e, "clean up old snapshot file failed");
        }

        info!(?final_path, "New local snapshot built");
        Ok((metadata, final_path))
    }

    pub(crate) async fn cleanup_snapshot(
        &self,
        retain_count: u64,
    ) -> Result<()> {
        self.catalog.prune(retain_count).await
    }

    pub(crate) fn get_latest_snapshot_metadata(&self) -> Option<SnapshotMetadata> {
        self.catalog.latest()
    }

    /// Load snapshot data as a stream of chunks (ZERO-COPY)
    pub(crate) async fn load_snapshot_data(
        &self,
        metadata: SnapshotMetadata,
        leader_term: u64,
    ) -> Result<BoxStream<'static, Result<SnapshotChunk>>> {
        let _timer = ScopedTimer::new("load_snapshot_data");
        let transfer_meta = self.prepare_transfer_meta(metadata).await?;

        debug!(
            "Loading snapshot from file: {:?} ({} chunks)",
            transfer_meta.file_path, transfer_meta.total_chunks
        );

        // Use zero-copy memory mapping for efficient reads
        let file = tokio::fs::File::open(&transfer_meta.file_path)
            .await
            .map_err(StorageError::IoError)?;
        let mmap = unsafe { MmapOptions::new().map(&file).map_err(StorageError::IoError)? };
        let mmap_arc = Arc::new(mmap);

        let node_id = self.node_id;
        let chunk_size = transfer_meta.chunk_size;
        let total_chunks = transfer_meta.total_chunks;
        let metadata = transfer_meta.metadata;

        let stream = try_stream! {
            for seq in 0..total_chunks {
                let start = (seq as usize) * chunk_size;
                let end = std::cmp::min(start + chunk_size, mmap_arc.len());

                if start >= mmap_arc.len() {
                    break;
                }

                // ZERO-COPY: Create Bytes that references the memory map
                let chunk_data = zero_copy_bytes_from_mmap(mmap_arc.clone(), start, end);

                let checksum = crc32fast::hash(&chunk_data).to_be_bytes();
                let chunk_checksum = Bytes::copy_from_slice(&checksum);

                yield SnapshotChunk {
                    leader_term,
                    leader_id: node_id,
                    metadata: if seq == 0 { Some(metadata.clone()) } else { None },
                    seq,
                    total_chunks,
                    data: chunk_data,
                    chunk_checksum,
                };
            }
        };

        Ok(Box::pin(stream))
    }

    /// Create transfer metadata with precomputed values
    async fn prepare_transfer_meta(
        &self,
        metadata: SnapshotMetadata,
    ) -> Result<SnapshotTransferMeta> {
        let last_included = metadata.last_included.ok_or_else(|| {
            SnapshotError::OperationFailed("No last_included in metadata".to_string())
        })?;

        let file_path = self.path_mgr.final_snapshot_path(&last_included);
        let file_meta = tokio::fs::metadata(&file_path).await.map_err(StorageError::IoError)?;
        let file_size = file_meta.len();
        let chunk_size = self.snapshot_config.chunk_size;

        // Precompute total chunks once
        let total_chunks = file_size.div_ceil(chunk_size as u64) as u32;

        Ok(SnapshotTransferMeta {
            metadata,
            total_chunks,
            chunk_size,
            file_size,
            file_path,
        })
    }

    async fn compress_directory(
        &self,
        source_dir: &Path,
        dest_path: &Path,
    ) -> Result<()> {
        let source_dir = source_dir.to_path_buf();
        let dest_path = dest_path.to_path_buf();
        tokio::task::spawn_blocking(move || archive::pack(&source_dir, &dest_path))
            .await
            .map_err(|e| {
                SnapshotError::OperationFailed(format!("Snapshot packing task failed: {e}"))
            })?
    }

    async fn decompress_to_directory(
        &self,
        compressed_path: &Path,
        target_dir: &Path,
        limits: UnpackLimits,
    ) -> Result<()> {
        // Reject a file that is not a gzip archive before reading any of it.
        validate_compressed_format(compressed_path)?;

        let compressed_path = compressed_path.to_path_buf();
        let target_dir = target_dir.to_path_buf();
        tokio::task::spawn_blocking(move || archive::unpack(&compressed_path, &target_dir, &limits))
            .await
            .map_err(|e| {
                SnapshotError::OperationFailed(format!("Snapshot unpacking task failed: {e}"))
            })?
    }

    /// Shared by `prepare_snapshot_stream`'s first-chunk handling and its remaining-chunk
    /// loop: validate checksum, write to the assembler, ACK. Kept as one function so the
    /// two call sites can't silently drift apart.
    async fn validate_and_write_chunk(
        assembler: &mut SnapshotAssembler,
        chunk: SnapshotChunk,
        ack_tx: &mpsc::Sender<SnapshotAck>,
    ) -> Result<()> {
        if !validate_checksum(&chunk.data, &chunk.chunk_checksum) {
            ack_tx
                .send(SnapshotAck {
                    seq: chunk.seq,
                    status: ChunkStatus::ChecksumMismatch.into(),
                    next_requested: chunk.seq,
                })
                .await
                .map_err(|e| SnapshotError::OperationFailed(format!("Failed to send ACK: {e}")))?;
            return Err(
                SnapshotError::OperationFailed("Checksum validation failed".to_string()).into(),
            );
        }

        assembler.write_chunk(chunk.seq, chunk.data).await?;

        ack_tx
            .send(SnapshotAck {
                seq: chunk.seq,
                status: ChunkStatus::Accepted.into(),
                next_requested: chunk.seq + 1,
            })
            .await
            .map_err(|e| SnapshotError::OperationFailed(format!("Failed to send ACK: {e}")))?;

        Ok(())
    }

    /// Deletes everything in the snapshot directory except the recorded snapshots. Startup only.
    pub(crate) async fn remove_leftover_snapshots(&self) -> Result<()> {
        self.catalog.remove_leftovers().await
    }

    #[cfg(test)]
    pub(crate) fn snapshot_in_progress(&self) -> bool {
        self.snapshot_in_progress.load(Ordering::Acquire)
    }
}

/// Helper function to create zero-copy Bytes from memory map
fn zero_copy_bytes_from_mmap(
    mmap_arc: Arc<Mmap>,
    start: usize,
    end: usize,
) -> Bytes {
    // Get a slice of the memory map
    let slice = &mmap_arc[start..end];
    Bytes::copy_from_slice(slice)
}
