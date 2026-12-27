use std::ops::RangeInclusive;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use d_engine_proto::server::storage::SnapshotAck;
use d_engine_proto::server::storage::SnapshotChunk;
use d_engine_proto::server::storage::SnapshotMetadata;
use futures::stream::BoxStream;
use tokio::sync::mpsc;

use crate::CapturedLocalSnapshot;
use crate::NewCommitData;
use crate::PreparedSnapshot;
use crate::Result;
use crate::SnapshotConfig;
use crate::SnapshotTransfer;
use crate::StateMachine;
use crate::StateMachineHandler;
use crate::TypeConfig;
use crate::alias::SMOF;
use crate::alias::SNP;
use crate::client::KvEntry;
use crate::state_machine_handler::applied_state::AppliedState;

/// Reads the state machine: how far it has applied, waiting for an index, and reading keys.
/// Snapshot files are handled by `SnapshotTransfer`; the snapshot methods of
/// [`StateMachineHandler`] forward to it.
#[derive(Debug)]
pub struct DefaultStateMachineHandler<T>
where
    T: TypeConfig,
{
    pending_commit: AtomicU64, // The highest pending commit index
    state_machine: Arc<SMOF<T>>,

    applied: Arc<AppliedState>,
    applied_notify_rx: tokio::sync::watch::Receiver<u64>,

    snapshots: SnapshotTransfer<T>,
}

#[async_trait]
impl<T> StateMachineHandler<T> for DefaultStateMachineHandler<T>
where
    T: TypeConfig,
{
    fn last_applied(&self) -> u64 {
        self.applied.load()
    }

    /// Get the interval to be processed
    fn pending_range(&self) -> Option<RangeInclusive<u64>> {
        let last_applied = self.applied.load();
        let pending_commit = self.pending_commit.load(Ordering::Acquire);

        if pending_commit > last_applied {
            Some((last_applied + 1)..=pending_commit)
        } else {
            None
        }
    }

    /// Update pending commit index
    fn update_pending(
        &self,
        new_commit: u64,
    ) {
        let mut current = self.pending_commit.load(Ordering::Acquire);
        while new_commit > current {
            match self.pending_commit.compare_exchange_weak(
                current,
                new_commit,
                Ordering::Release,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(e) => current = e,
            }
        }
    }

    async fn wait_applied(
        &self,
        target_index: u64,
        timeout: Duration,
    ) -> Result<()> {
        let mut rx = self.applied_notify_rx.clone();

        // Fast path: check if already applied (avoid timeout future overhead)
        {
            let current = *rx.borrow();
            if current >= target_index {
                return Ok(());
            }
        }

        // Slow path: need to wait for notification
        tokio::time::timeout(timeout, async {
            loop {
                rx.changed()
                    .await
                    .map_err(|_| crate::Error::Fatal("apply notify channel closed".into()))?;

                let current = *rx.borrow();
                if current >= target_index {
                    return Ok(());
                }
            }
        })
        .await
        .map_err(|_| {
            let current_applied = *rx.borrow();
            crate::Error::Fatal(format!(
                "Timeout waiting for state machine to apply index {target_index} \
                 (timeout: {timeout:?}, current_applied: {current_applied})"
            ))
        })?
    }

    fn read_from_state_machine(
        &self,
        keys: Vec<Bytes>,
    ) -> Result<Vec<KvEntry>> {
        let values = self.state_machine.get_multi(&keys)?;
        Ok(keys
            .into_iter()
            .zip(values)
            .filter_map(|(key, value)| value.map(|value| KvEntry { key, value }))
            .collect())
    }

    async fn prepare_snapshot_stream(
        &self,
        first_chunk: SnapshotChunk,
        remaining_chunks: mpsc::Receiver<SnapshotChunk>,
        ack_tx: mpsc::Sender<SnapshotAck>,
        config: &SnapshotConfig,
    ) -> Result<PreparedSnapshot> {
        self.snapshots
            .prepare_snapshot_stream(first_chunk, remaining_chunks, ack_tx, config)
            .await
    }

    fn should_snapshot(
        &self,
        new_commit_data: NewCommitData,
    ) -> bool {
        self.snapshots.should_snapshot(new_commit_data)
    }

    fn try_begin_local_snapshot_capture(&self) -> Result<()> {
        self.snapshots.try_begin_local_snapshot_capture()
    }

    fn end_local_snapshot_capture(&self) {
        self.snapshots.end_local_snapshot_capture()
    }

    async fn build_local_snapshot(
        &self,
        captured: CapturedLocalSnapshot,
    ) -> Result<(SnapshotMetadata, PathBuf)> {
        self.snapshots.build_local_snapshot(captured).await
    }

    async fn cleanup_snapshot(
        &self,
        retain_count: u64,
    ) -> Result<()> {
        self.snapshots.cleanup_snapshot(retain_count).await
    }

    fn get_latest_snapshot_metadata(&self) -> Option<SnapshotMetadata> {
        self.snapshots.get_latest_snapshot_metadata()
    }

    async fn load_snapshot_data(
        &self,
        metadata: SnapshotMetadata,
        leader_term: u64,
    ) -> Result<BoxStream<'static, Result<SnapshotChunk>>> {
        self.snapshots.load_snapshot_data(metadata, leader_term).await
    }
}

impl<T> DefaultStateMachineHandler<T>
where
    T: TypeConfig,
{
    pub fn new(
        node_id: u32,
        last_applied_index: u64,
        state_machine: Arc<SMOF<T>>,
        snapshots_dir: PathBuf,
        snapshot_config: SnapshotConfig,
        snapshot_policy: SNP<T>,
    ) -> Self {
        let (applied, applied_notify_rx) = AppliedState::new(last_applied_index);
        let snapshots = SnapshotTransfer::new(
            node_id,
            state_machine.clone(),
            snapshots_dir,
            snapshot_config,
            snapshot_policy,
        );
        Self {
            pending_commit: AtomicU64::new(0),
            state_machine,
            applied,
            applied_notify_rx,
            snapshots,
        }
    }

    /// Deletes everything in the snapshot directory except the recorded snapshots. Startup only.
    pub async fn remove_leftover_snapshots(&self) -> Result<()> {
        self.snapshots.remove_leftover_snapshots().await
    }

    #[cfg(test)]
    pub(crate) fn pending_commit(&self) -> u64 {
        self.pending_commit.load(Ordering::Acquire)
    }

    #[cfg(test)]
    pub(crate) fn snapshot_in_progress(&self) -> bool {
        self.snapshots.snapshot_in_progress()
    }

    /// Test helper: simulate state machine applying to target index
    #[cfg(test)]
    pub(crate) fn test_simulate_apply(
        &self,
        target_index: u64,
    ) {
        self.applied.advance(target_index);
    }
}

/// Constructs a paired reader/writer sharing one `AppliedState` and one `state_machine`
/// handle. This is the only place `DefaultStateMachineWriter` should be built alongside
/// its reader — `StateMachineWorker` must be the sole holder of the writer half.
pub fn new_reader_writer_pair<T: TypeConfig>(
    node_id: u32,
    last_applied_index: u64,
    state_machine: Arc<SMOF<T>>,
    snapshots_dir: PathBuf,
    snapshot_config: SnapshotConfig,
    snapshot_policy: SNP<T>,
    watch_event_tx: Option<tokio::sync::broadcast::Sender<d_engine_proto::client::WatchResponse>>,
    prev_kv_watcher_count: Arc<std::sync::atomic::AtomicUsize>,
) -> (
    DefaultStateMachineHandler<T>,
    crate::DefaultStateMachineWriter<T>,
) {
    let (applied, applied_notify_rx) = AppliedState::new(last_applied_index);
    let snapshots = SnapshotTransfer::new(
        node_id,
        state_machine.clone(),
        snapshots_dir,
        snapshot_config,
        snapshot_policy,
    );
    let writer = crate::DefaultStateMachineWriter::new(
        node_id,
        state_machine.clone(),
        applied.clone(),
        snapshots.path_mgr(),
        snapshots.catalog(),
        watch_event_tx,
        prev_kv_watcher_count,
    );
    let reader = DefaultStateMachineHandler {
        pending_commit: AtomicU64::new(0),
        state_machine,
        applied,
        applied_notify_rx,
        snapshots,
    };
    (reader, writer)
}
