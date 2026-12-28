use std::path::PathBuf;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use d_engine_proto::common::Entry;
use d_engine_proto::server::storage::SnapshotMetadata;
use tracing::error;
use tracing::info;
use tracing::trace;
use tracing::warn;

use super::StateMachineWriterOps;
#[cfg(feature = "watch")]
use crate::ApplyEntry;
use crate::ApplyResult;
#[cfg(feature = "watch")]
use crate::BatchOp;
use crate::CapturedLocalSnapshot;
#[cfg(feature = "watch")]
use crate::Command;
use crate::OwnedSnapshotDir;
use crate::Result;
use crate::SnapshotApplyResult;
use crate::SnapshotError;
use crate::SnapshotPathManager;
use crate::StateMachine;
use crate::TypeConfig;
use crate::alias::SMOF;
use crate::convert::classify_error;
use crate::decode_entries;
use crate::file_io::compute_checksum_from_folder_path;
use crate::scoped_timer::ScopedTimer;
use crate::snapshot::catalog::SnapshotCatalog;
use crate::state_machine_handler::applied_state::AppliedState;

/// The only type allowed to run destructive state-machine mutations — held exclusively
/// by `StateMachineWorker`. Shares `state_machine`/`applied` with its paired
/// `DefaultStateMachineHandler` (constructed together, see `builder.rs`), but owns the
/// watch-broadcast fields exclusively: nothing on the reader side touches them.
#[derive(Debug)]
pub struct DefaultStateMachineWriter<T>
where
    T: TypeConfig,
{
    node_id: u32,
    state_machine: Arc<SMOF<T>>,
    applied: Arc<AppliedState>,

    /// Shared with the paired `DefaultStateMachineHandler` — same `Arc`, same naming
    /// convention, so temp/final paths computed by capture (here) and by
    /// build/cleanup (reader side) never drift apart.
    path_mgr: Arc<SnapshotPathManager>,

    /// Shared with the paired handler: records the snapshots this node holds.
    catalog: Arc<SnapshotCatalog>,

    #[cfg(feature = "watch")]
    watch_event_tx: Option<tokio::sync::broadcast::Sender<d_engine_proto::client::WatchResponse>>,
    #[cfg(feature = "watch")]
    prev_kv_watcher_count: Arc<std::sync::atomic::AtomicUsize>,
}

impl<T: TypeConfig> DefaultStateMachineWriter<T> {
    pub(crate) fn new(
        node_id: u32,
        state_machine: Arc<SMOF<T>>,
        applied: Arc<AppliedState>,
        path_mgr: Arc<SnapshotPathManager>,
        catalog: Arc<SnapshotCatalog>,
        #[cfg_attr(not(feature = "watch"), allow(unused_variables))] watch_event_tx: Option<
            tokio::sync::broadcast::Sender<d_engine_proto::client::WatchResponse>,
        >,
        #[cfg_attr(not(feature = "watch"), allow(unused_variables))] prev_kv_watcher_count: Arc<
            std::sync::atomic::AtomicUsize,
        >,
    ) -> Self {
        Self {
            node_id,
            state_machine,
            applied,
            path_mgr,
            catalog,
            #[cfg(feature = "watch")]
            watch_event_tx,
            #[cfg(feature = "watch")]
            prev_kv_watcher_count,
        }
    }
}

#[async_trait]
impl<T: TypeConfig> StateMachineWriterOps<T> for DefaultStateMachineWriter<T> {
    async fn apply_chunk(
        &self,
        chunk: Vec<Entry>,
    ) -> Result<Vec<ApplyResult>> {
        let _timer = ScopedTimer::new("apply_chunk");
        let start = std::time::Instant::now();
        let chunk_size = chunk.len();

        metrics::counter!(
            "core.state_machine.apply_chunk.count",
            &[("node_id", self.node_id.to_string())]
        )
        .increment(1);

        let last_index = chunk.last().map(|entry| entry.index);
        trace!(
            "[node-{}] apply_chunk::entry={:?} last_index: {:?}",
            self.node_id, &chunk, last_index
        );

        let sm = self.state_machine.clone();
        let apply_entries = decode_entries(chunk)?;

        #[cfg(feature = "watch")]
        let prev_values: Option<Vec<Option<bytes::Bytes>>> = if self.watch_event_tx.is_some()
            && self.prev_kv_watcher_count.load(std::sync::atomic::Ordering::Relaxed) > 0
        {
            Some(read_prev_values(&*sm, &apply_entries))
        } else {
            None
        };

        let apply_t0 = std::time::Instant::now();
        let apply_result = sm.apply_chunk(&apply_entries).await;
        let apply_elapsed = apply_t0.elapsed();
        metrics::counter!(
            "core.state_machine.apply.busy_nanos_total",
            &[("node_id", self.node_id.to_string())]
        )
        .increment(apply_elapsed.as_nanos() as u64);

        #[cfg(feature = "watch")]
        if let Ok(ref results) = apply_result
            && let Some(ref tx) = self.watch_event_tx
        {
            broadcast_watch_events(&apply_entries, results, tx, prev_values.as_deref());
        }

        let duration_ms = start.elapsed().as_secs_f64() * 1000.0;
        metrics::histogram!(
            "core.state_machine.apply_chunk.duration_ms",
            &[("node_id", self.node_id.to_string())]
        )
        .record(duration_ms);
        metrics::histogram!(
            "core.state_machine.apply_chunk.batch_size",
            &[("node_id", self.node_id.to_string())]
        )
        .record(chunk_size as f64);

        match &apply_result {
            Ok(_) => {
                if let Some(idx) = last_index {
                    self.applied.advance(idx);
                    metrics::gauge!(
                        "core.raft.apply_index",
                        &[("node_id", self.node_id.to_string())]
                    )
                    .set(idx as f64);
                }
                metrics::counter!(
                    "core.state_machine.apply_chunk.success",
                    &[("node_id", self.node_id.to_string())]
                )
                .increment(1);
            }
            Err(e) => {
                let error_type = classify_error(e);
                metrics::counter!(
                    "core.state_machine.apply_chunk.error",
                    &[
                        ("node_id", self.node_id.to_string()),
                        ("error_type", error_type)
                    ]
                )
                .increment(1);
            }
        }

        apply_result.map_err(Into::into)
    }

    async fn install_prepared_snapshot(
        &self,
        metadata: SnapshotMetadata,
        dir: PathBuf,
    ) -> Result<SnapshotApplyResult> {
        // The engine, not the state machine, decides whether a snapshot is installed. A snapshot
        // without a boundary cannot be classified at all, so it is rejected rather than guessed.
        let incoming = metadata.last_included.ok_or_else(|| {
            SnapshotError::OperationFailed("Missing last_included in snapshot metadata".into())
        })?;
        let current = self.state_machine.last_applied();
        match incoming.index.cmp(&current.index) {
            std::cmp::Ordering::Less => {
                info!(?incoming, ?current, "Ignoring stale snapshot");
                return Ok(SnapshotApplyResult::IgnoredStale { current });
            }
            std::cmp::Ordering::Equal if incoming.term == current.term => {
                info!(?incoming, ?current, "Ignoring duplicate snapshot");
                return Ok(SnapshotApplyResult::IgnoredDuplicate { current });
            }
            // The same log index with a different term means the two histories disagree. That
            // is a real inconsistency: it must be neither ignored nor installed over.
            std::cmp::Ordering::Equal => {
                return Err(SnapshotError::BoundaryConflict {
                    index: current.index,
                    local_term: current.term,
                    incoming_term: incoming.term,
                }
                .into());
            }
            std::cmp::Ordering::Greater => {}
        }

        // Only a snapshot that will be installed is read and hashed. The checksum guarantees a
        // state machine only ever receives a directory that matches what the leader exported.
        let computed = compute_checksum_from_folder_path(&dir).await?;
        if metadata.checksum.as_ref() != computed.as_ref() {
            error!(
                "Snapshot checksum mismatch! Computed: {:?}, Expected: {:?}",
                computed, metadata.checksum
            );
            return Err(SnapshotError::ChecksumMismatch.into());
        }

        self.state_machine.apply_snapshot_from_file(&metadata, dir).await?;

        // The state machine must now be at the snapshot's boundary. If it is not, the engine
        // would believe the node is still behind and replay entries that the installed state
        // already contains, so this is reported instead of carried on from.
        let reached = self.state_machine.last_applied();
        if reached != incoming {
            return Err(SnapshotError::OperationFailed(format!(
                "state machine reports last_applied {reached:?} after installing a snapshot that \
                 ends at {incoming:?}"
            ))
            .into());
        }

        self.applied.advance(incoming.index);

        // The snapshot is installed, so this node now holds it: the archive was kept at its final
        // path when it was received. A failure to record it does not undo the install.
        let archive = self.path_mgr.final_snapshot_path(&incoming);
        if tokio::fs::try_exists(&archive).await.unwrap_or(false) {
            if let Err(e) = self.catalog.publish(&metadata).await {
                error!(?e, "Failed to record the installed snapshot");
            }
        } else {
            warn!(
                ?archive,
                "The installed snapshot's archive is missing; not recorded"
            );
        }

        Ok(SnapshotApplyResult::Applied {
            last_included: incoming,
        })
    }
    async fn capture_local_snapshot(&self) -> Result<CapturedLocalSnapshot> {
        // The position is read before and after the export only to bound what the state machine
        // may return; the label comes from the state machine, which reads it from the view it
        // exported.
        let before = self.state_machine.last_applied();
        let temp_path = self.path_mgr.temp_work_path(&before);

        // A crashed/killed previous attempt at this exact index can leave temp_path
        // behind; without removing it first, generate_snapshot_data fails with
        // "File exists" forever.
        if let Err(e) = tokio::fs::remove_dir_all(&temp_path).await
            && e.kind() != std::io::ErrorKind::NotFound
        {
            return Err(SnapshotError::OperationFailed(format!(
                "Failed to remove stale temp directory: {e}"
            ))
            .into());
        }

        // generate_snapshot_data only exports the state; it does not publish snapshot
        // metadata. The metadata is published later, once the archive is durably built.
        let exported = match self.state_machine.generate_snapshot_data(temp_path.clone()).await {
            Ok(position) => position,
            Err(e) => {
                let _ = tokio::fs::remove_dir_all(&temp_path).await;
                return Err(e.into());
            }
        };
        let after = self.state_machine.last_applied();
        if exported.index < before.index || exported.index > after.index {
            let _ = tokio::fs::remove_dir_all(&temp_path).await;
            return Err(SnapshotError::OperationFailed(format!(
                "state machine exported a snapshot at {exported:?}, outside the range                  {before:?}..={after:?} that it applied while exporting"
            ))
            .into());
        }
        let last_included = exported;

        // The framework, not the state machine, checksums the exported directory.
        let checksum = match compute_checksum_from_folder_path(&temp_path).await {
            Ok(sum) => Bytes::copy_from_slice(&sum),
            Err(e) => {
                let _ = tokio::fs::remove_dir_all(&temp_path).await;
                return Err(e);
            }
        };

        Ok(CapturedLocalSnapshot {
            metadata: SnapshotMetadata {
                last_included: Some(last_included),
                checksum,
            },
            temp_dir: OwnedSnapshotDir::from_existing(temp_path)?,
        })
    }

    fn close(&self) -> Result<()> {
        self.state_machine.close().map_err(Into::into)
    }
}

/// Read the current value for every write operation in `chunk`, before applying.
///
/// Returns one `Option<Bytes>` per entry in the same order:
/// - `Some(value)` for Insert / Delete / CAS entries (empty Bytes if key didn't exist)
/// - `None` for Noop entries (no prev_value needed)
///
/// Uses a per-batch overlay so two writes to the same key within one chunk produce
/// correct prev_values: the second write sees the first write's value, not the
/// pre-batch SM state.
#[cfg(feature = "watch")]
pub(crate) fn read_prev_values(
    sm: &dyn crate::StateMachine,
    chunk: &[ApplyEntry],
) -> Vec<Option<bytes::Bytes>> {
    use std::collections::HashMap;

    let mut overlay: HashMap<bytes::Bytes, Option<bytes::Bytes>> = HashMap::new();
    let mut result = Vec::with_capacity(chunk.len());

    for entry in chunk {
        let prev = match &entry.command {
            Command::Insert { key, value, .. } => {
                let prev = overlay.get(key).cloned().unwrap_or_else(|| sm.get(key).ok().flatten());
                overlay.insert(key.clone(), Some(value.clone()));
                Some(prev.unwrap_or_default())
            }
            Command::Delete { key } => {
                let prev = overlay.get(key).cloned().unwrap_or_else(|| sm.get(key).ok().flatten());
                overlay.insert(key.clone(), None);
                Some(prev.unwrap_or_default())
            }
            Command::CompareAndSwap { key, .. } => {
                let prev = overlay.get(key).cloned().unwrap_or_else(|| sm.get(key).ok().flatten());
                // CAS outcome is unknown before apply; skip overlay update.
                // Same-key CAS pairs in one batch are rare and semantically ambiguous.
                Some(prev.unwrap_or_default())
            }
            Command::Noop => None,
            Command::Batch { ops: _ } => None,
        };
        result.push(prev);
    }
    result
}

/// Broadcast watch events for applied chunk entries (fire-and-forget).
///
/// Receives already-decoded `&[ApplyEntry]` — no proto decode happens here.
/// Non-blocking: if channel is full, oldest events are dropped (lagging receivers).
///
/// `results` must have the same length as `chunk` (enforced by StateMachineHandler contract).
/// CAS entries where `results[i].succeeded == false` are skipped — no mutation occurred.
/// `prev_values`: optional slice of pre-apply values (None = no prev_kv watcher active).
#[cfg(feature = "watch")]
#[inline]
pub(crate) fn broadcast_watch_events(
    chunk: &[ApplyEntry],
    results: &[ApplyResult],
    tx: &tokio::sync::broadcast::Sender<d_engine_proto::client::WatchResponse>,
    prev_values: Option<&[Option<bytes::Bytes>]>,
) {
    use d_engine_proto::client::WatchEventType;
    use d_engine_proto::client::WatchResponse;

    for (i, entry) in chunk.iter().enumerate() {
        let prev_value =
            prev_values.and_then(|pv| pv.get(i)).and_then(|v| v.clone()).unwrap_or_default();

        let events: Vec<WatchResponse> = match &entry.command {
            Command::Insert { key, value, .. } => vec![WatchResponse {
                key: key.clone(),
                value: value.clone(),
                prev_value,
                event_type: WatchEventType::Put as i32,
                error: 0,
                revision: entry.index,
            }],
            Command::Delete { key } => vec![WatchResponse {
                key: key.clone(),
                value: bytes::Bytes::new(),
                prev_value,
                event_type: WatchEventType::Delete as i32,
                error: 0,
                revision: entry.index,
            }],
            Command::CompareAndSwap { key, value, .. } => {
                // Only broadcast if CAS actually mutated the value.
                // A failed CAS leaves the key unchanged — no watch event.
                if results.get(i).is_some_and(|r| r.succeeded) {
                    vec![WatchResponse {
                        key: key.clone(),
                        value: value.clone(),
                        prev_value,
                        event_type: WatchEventType::Put as i32,
                        error: 0,
                        revision: entry.index,
                    }]
                } else {
                    vec![]
                }
            }
            Command::Noop => vec![],
            // Batch: one event per op. prev_value is not supported per-op yet
            // (read_prev_values returns one value per ApplyEntry, not per BatchOp).
            Command::Batch { ops } => ops
                .iter()
                .map(|op| match op {
                    BatchOp::Insert { key, value } => WatchResponse {
                        key: key.clone(),
                        value: value.clone(),
                        prev_value: bytes::Bytes::new(),
                        event_type: WatchEventType::Put as i32,
                        error: 0,
                        revision: entry.index,
                    },
                    BatchOp::Delete { key } => WatchResponse {
                        key: key.clone(),
                        value: bytes::Bytes::new(),
                        prev_value: bytes::Bytes::new(),
                        event_type: WatchEventType::Delete as i32,
                        error: 0,
                        revision: entry.index,
                    },
                })
                .collect(),
        };

        for ev in events {
            // Fire-and-forget: ignore send errors (no receivers or lagging)
            let _ = tx.send(ev);
        }
    }
}
