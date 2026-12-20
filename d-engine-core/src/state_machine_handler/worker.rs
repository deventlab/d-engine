use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;

use tokio::sync::mpsc;
use tracing::debug;
use tracing::error;
use tracing::info;
use tracing::warn;

use crate::InternalEvent;
use crate::PreparedSnapshot;
use crate::Result;
use crate::SnapshotApplyResult;
use crate::SnapshotError;
use crate::StateMachineCommand;
use crate::StateMachineWriterOps;
use crate::TypeConfig;
use crate::alias::SMWOF;

/// Owns an installing snapshot's unpacked directory. If the install is dropped before it ends
/// (the host shut the runtime down while the import still runs on the blocking pool), the
/// directory is left on disk instead of being deleted under the import.
pub(super) struct InstallDir(pub(super) Option<tempfile::TempDir>);

impl Drop for InstallDir {
    fn drop(&mut self) {
        if let Some(dir) = self.0.take() {
            let path = dir.keep();
            warn!("snapshot install interrupted; leaving {path:?} on disk");
        }
    }
}

/// Shared, read-only-after-construction context `handle_command` needs — split out
/// from `sm_apply_rx` (which needs `&mut` exclusive access in the loop) purely to
/// keep `handle_command`'s own argument count sane (was 9, clippy's cap is 8).
struct HandlerContext<T: TypeConfig> {
    node_id: u32,
    state_machine_writer: Arc<SMWOF<T>>,
    sm_apply_tx: mpsc::UnboundedSender<StateMachineCommand>,
    internal_event_tx: mpsc::UnboundedSender<InternalEvent>,
    capture_install_lock: Arc<tokio::sync::Mutex<()>>,
    capture_cleanup_lock: Arc<tokio::sync::Mutex<()>>,
    install_epoch: Arc<AtomicU64>,
}

/// State Machine Worker
///
/// Decouples state machine apply operations from the Raft loop.
/// Runs as its own task, so the Raft loop never waits for apply_chunk. Slow storage calls
/// inside it must go to the blocking pool.
///
/// Sole authority for ordering and outcome of state-machine mutations and snapshot
/// lifecycle decisions (ApplyEntries, InstallSnapshot, CaptureLocalSnapshot — see
/// `StateMachineCommand`). ApplyEntries/InstallSnapshot run inline here; the slow
/// CaptureLocalSnapshot export runs in a supervised background task (#436) that
/// reports back into this same queue (`LocalSnapshotReady`) instead of deciding or
/// replying on its own. Nothing else may call `apply_chunk`/
/// `apply_snapshot_from_file`/`capture_local_snapshot` directly.
///
/// Holds its own clone of `sm_apply_tx` for that self-report, so the channel never
/// closes on its own — dropping every external `StateMachineCommandSender` does NOT
/// stop this Worker. Shutdown goes through `StateMachineCommand::Shutdown`.
///
/// InstallSnapshot always waits for the capture/install lock inline — while it
/// waits, subsequent queued commands (including ApplyEntries) wait behind it too.
/// Only CaptureLocalSnapshot is guaranteed not to block the queue.
///
/// On `Shutdown`:
/// - everything queued before it has already been applied (the queue is FIFO);
/// - commands queued after it are ignored; a still-running capture is waited for.
pub struct StateMachineWorker<T: TypeConfig> {
    /// Executes the actual mutations.
    state_machine_writer: Arc<SMWOF<T>>,
    /// Own sender — lets a finished capture report back into this queue (#436).
    sm_apply_tx: mpsc::UnboundedSender<StateMachineCommand>,
    /// Incoming command queue.
    sm_apply_rx: mpsc::UnboundedReceiver<StateMachineCommand>,
    /// Reports apply/fatal results back to the Raft loop.
    internal_event_tx: mpsc::UnboundedSender<InternalEvent>,
    /// Coordinates CaptureLocalSnapshot vs InstallSnapshot only (#436).
    capture_install_lock: Arc<tokio::sync::Mutex<()>>,
    /// Separate from `capture_install_lock` on purpose (#442): merging them deadlocks
    /// `InstallSnapshot`'s inline lock wait against a `LocalSnapshotReady` message that
    /// can only be dequeued after that wait returns.
    capture_cleanup_lock: Arc<tokio::sync::Mutex<()>>,
    /// Bumped on each successful install; lets a capture detect it was superseded.
    install_epoch: Arc<AtomicU64>,
    /// For log lines only.
    node_id: u32,
}

impl<T: TypeConfig> StateMachineWorker<T> {
    pub fn new(
        node_id: u32,
        state_machine_writer: Arc<SMWOF<T>>,
        sm_apply_tx: mpsc::UnboundedSender<StateMachineCommand>,
        sm_apply_rx: mpsc::UnboundedReceiver<StateMachineCommand>,
        internal_event_tx: mpsc::UnboundedSender<InternalEvent>,
    ) -> Self {
        Self {
            state_machine_writer,
            sm_apply_tx,
            sm_apply_rx,
            internal_event_tx,
            capture_install_lock: Arc::new(tokio::sync::Mutex::new(())),
            capture_cleanup_lock: Arc::new(tokio::sync::Mutex::new(())),
            install_epoch: Arc::new(AtomicU64::new(0)),
            node_id,
        }
    }

    pub fn node_id(&self) -> u32 {
        self.node_id
    }

    pub async fn run(self) -> Result<()> {
        debug!("[Node-{}] SM Worker started", self.node_id);

        let node_id = self.node_id;
        let mut sm_apply_rx = self.sm_apply_rx;
        let ctx = HandlerContext {
            node_id,
            state_machine_writer: self.state_machine_writer,
            sm_apply_tx: self.sm_apply_tx,
            internal_event_tx: self.internal_event_tx,
            capture_install_lock: self.capture_install_lock,
            capture_cleanup_lock: self.capture_cleanup_lock,
            install_epoch: self.install_epoch,
        };

        let result = Self::drain_until_shutdown(&ctx, &mut sm_apply_rx).await;

        // Last act, on every exit path: nothing is applied after this.
        // close() is synchronous and may wait on disk for seconds; run it on the blocking pool
        // so the runtime thread stays free and the caller's shutdown timeout can still fire.
        let writer = ctx.state_machine_writer.clone();
        let closed = tokio::task::spawn_blocking(move || writer.close())
            .await
            .unwrap_or_else(|e| Err(e.into()));

        if let Err(e) = &closed {
            error!(
                "[Node-{}] SM Worker failed to close the state machine: {:?}",
                node_id, e
            );
        }
        info!("[Node-{}] SM Worker shutdown complete", node_id);
        // A drain failure is the root cause; a close failure is reported only when the drain
        // itself was fine.
        result.and(closed)
    }

    /// Applies queued commands in order until `Shutdown`, then waits for a running capture.
    async fn drain_until_shutdown(
        ctx: &HandlerContext<T>,
        sm_apply_rx: &mut mpsc::UnboundedReceiver<StateMachineCommand>,
    ) -> Result<()> {
        // Tracks the in-flight capture task so shutdown can wait for it (#436).
        let mut in_flight_capture: Option<tokio::task::JoinHandle<()>> = None;

        while let Some(command) = sm_apply_rx.recv().await {
            if matches!(command, StateMachineCommand::Shutdown) {
                info!("[Node-{}] SM Worker shutdown command received", ctx.node_id);
                break;
            }
            Self::handle_command(ctx, &mut in_flight_capture, command).await?;
        }

        // Wait for a still-running capture rather than leaving it orphaned — see
        // call_with_timing_guard's doc comment on why storage ops can't just be
        // dropped mid-flight.
        if let Some(handle) = in_flight_capture
            && let Err(e) = handle.await
        {
            error!(
                "[Node-{}] in-flight capture task panicked during shutdown: {:?}",
                ctx.node_id, e
            );
        }

        Ok(())
    }

    /// Single dispatch point for all `StateMachineCommand` variants — the
    /// only place allowed to touch the state machine's destructive APIs.
    async fn handle_command(
        ctx: &HandlerContext<T>,
        in_flight_capture: &mut Option<tokio::task::JoinHandle<()>>,
        command: StateMachineCommand,
    ) -> Result<()> {
        match command {
            StateMachineCommand::Shutdown => {
                // Acted on by `run()`; nothing to do here.
                Ok(())
            }
            StateMachineCommand::ApplyEntries { entries, sent_at } => {
                metrics::histogram!("core.raft.sm_worker.queue_wait_ms")
                    .record(sent_at.elapsed().as_secs_f64() * 1_000.0);
                Self::apply_and_notify(
                    &ctx.node_id,
                    &ctx.state_machine_writer,
                    &ctx.internal_event_tx,
                    entries,
                )
                .await
            }
            StateMachineCommand::InstallSnapshot { snapshot, response } => {
                // Leader-authoritative: always waits for the lock, never skips.
                let _guard = ctx.capture_install_lock.lock().await;

                let PreparedSnapshot { metadata, temp_dir } = snapshot;
                let dir = temp_dir.path().to_path_buf();
                // Must outlive the install; deleted after the reply below.
                let mut install_dir = InstallDir(Some(temp_dir));
                let result = call_with_timing_guard(
                    "install_prepared_snapshot",
                    Duration::from_secs(5),
                    ctx.state_machine_writer.install_prepared_snapshot(metadata, dir),
                )
                .await;
                if matches!(result, Ok(SnapshotApplyResult::Applied { .. })) {
                    ctx.install_epoch.fetch_add(1, Ordering::Release);
                }
                let _ = response.send(result);
                let temp_dir = install_dir.0.take();
                // Deleting the unpacked snapshot is disk work; do it on the blocking pool.
                let _ = tokio::task::spawn_blocking(move || drop(temp_dir)).await;
                Ok(())
            }
            StateMachineCommand::CaptureLocalSnapshot { response } => {
                // Spawned so the slow export never blocks this loop (#436).
                let writer = ctx.state_machine_writer.clone();
                let write_lock = ctx.capture_install_lock.clone();
                let cleanup_lock = ctx.capture_cleanup_lock.clone();
                let epoch = ctx.install_epoch.clone();
                let self_tx = ctx.sm_apply_tx.clone();

                let handle = tokio::spawn(async move {
                    // Checked first, before `write_lock` — a previous superseded
                    // capture's cleanup at this reusable path may still be running,
                    // and there is nothing useful to do until it clears (#442 review).
                    let Ok(cleanup_guard) = cleanup_lock.try_lock_owned() else {
                        let _ = response.send(Err(SnapshotError::CaptureSkipped.into()));
                        return;
                    };
                    let Ok(write_guard) = write_lock.try_lock_owned() else {
                        let _ = response.send(Err(SnapshotError::CaptureSkipped.into()));
                        return;
                    };
                    let epoch_before = epoch.load(Ordering::Acquire);
                    let captured = call_with_timing_guard(
                        "capture_local_snapshot",
                        Duration::from_secs(5),
                        writer.capture_local_snapshot(),
                    )
                    .await;
                    // Released immediately here, NOT carried into `LocalSnapshotReady`
                    // — `InstallSnapshot`'s inline wait on this same lock must only
                    // ever wait for an in-flight *write*, never for a queued message
                    // it can't process until its own handler already returned.
                    drop(write_guard);

                    // Fresh/stale decided on Worker's own loop, not here (#436).
                    let _ = self_tx.send(StateMachineCommand::LocalSnapshotReady {
                        captured,
                        epoch_before,
                        response,
                        guard: cleanup_guard,
                    });
                });
                // Keep the older handle if it's still running — that's the one worth waiting for.
                if in_flight_capture.as_ref().is_none_or(|h| h.is_finished()) {
                    *in_flight_capture = Some(handle);
                }
                Ok(())
            }
            StateMachineCommand::LocalSnapshotReady {
                captured,
                epoch_before,
                response,
                guard,
            } => {
                // Runs on Worker's loop, not the spawned task above — the only way
                // this stays FIFO-ordered with InstallSnapshot (#436). `guard` here
                // is `capture_cleanup_lock`'s guard, not `capture_install_lock`'s —
                // dropping it late (superseded branch below) only blocks the next
                // `CaptureLocalSnapshot`, never `InstallSnapshot`.
                match captured {
                    Err(e) => {
                        drop(guard);
                        let _ = response.send(Err(e));
                    }
                    Ok(captured) => {
                        // Leader install wins unconditionally — no boundary comparison (#436).
                        if ctx.install_epoch.load(Ordering::Acquire) != epoch_before {
                            tokio::spawn(async move {
                                let result = match captured.temp_dir.remove().await {
                                                   Ok(()) => Err(SnapshotError::CaptureSuperseded.into()),
                                                   Err(e) => Err(SnapshotError::OperationFailed(format!(
                                                       "capture superseded, but failed to synchronously remove its \
                                                        reusable temp directory: {e}"
                                                   )).into()),
                                               };
                                let _ = response.send(result);
                                drop(guard);
                            });
                        } else {
                            drop(guard);
                            let _ = response.send(Ok(captured));
                        }
                    }
                };
                Ok(())
            }
        }
    }

    async fn apply_and_notify(
        node_id: &u32,
        state_machine_writer: &Arc<SMWOF<T>>,
        internal_event_tx: &mpsc::UnboundedSender<InternalEvent>,
        entries: Vec<d_engine_proto::common::Entry>,
    ) -> Result<()> {
        // Apply all entries at once (no chunking)
        match call_with_timing_guard(
            "apply_chunk",
            Duration::from_secs(1),
            state_machine_writer.apply_chunk(entries),
        )
        .await
        {
            Ok(results) => {
                if let Some(last) = results.last() {
                    debug!(
                        "[Node-{}] SM apply completed: last_index={}",
                        node_id, last.index
                    );

                    // Send via internal_event_tx (P2, unbounded) to prevent priority inversion:
                    // ApplyCompleted is internal (driven by commit) and must not be
                    // starved by external RPCs on event_tx (P4, bounded).
                    if let Err(e) = internal_event_tx.send(InternalEvent::ApplyCompleted {
                        last_index: last.index,
                        results,
                        sent_at: tokio::time::Instant::now(),
                    }) {
                        error!(
                            "[Node-{}] Failed to send ApplyCompleted event: {:?}",
                            node_id, e
                        );
                        return Err(crate::Error::Fatal(format!(
                            "ApplyCompleted event send failed: {e:?}",
                        )));
                    }
                }
                Ok(())
            }
            Err(e) => {
                error!("[Node-{}] SM apply failed: {:?}", node_id, e);

                // Send FatalError via internal_event_tx (unbounded) — must not block waiting for
                // space on the bounded event_tx when the node is already in fatal state.
                if let Err(send_err) = internal_event_tx.send(InternalEvent::FatalError {
                    source: "StateMachine".to_string(),
                    error: format!("{e:?}"),
                }) {
                    error!(
                        "[Node-{}] Failed to send FatalError event: {:?}",
                        node_id, send_err
                    );
                }

                Err(e)
            }
        }
    }

    /// Closes the state machine of a worker that was never started.
    pub(super) fn close(self) -> Result<()> {
        self.state_machine_writer.close()
    }
}

/// Runs `call` to completion, warning (not cancelling) if it takes longer than
/// `threshold`. Never drops the underlying future — a `tokio::time::timeout` here
/// would risk aborting a half-done destructive storage operation (e.g. a WriteBatch
/// commit or a column-family drop/rebuild) mid-flight, leaving it in an unknown
/// state. This only makes slow calls observable; it does not bound them — a
/// third-party `StateMachine` implementation is not guaranteed to be fast.
pub(super) async fn call_with_timing_guard<F, T>(
    label: &'static str,
    threshold: Duration,
    call: F,
) -> T
where
    F: std::future::Future<Output = T>,
{
    tokio::pin!(call);
    tokio::select! {
        result = &mut call => result,
        _ = tokio::time::sleep(threshold) => {
            warn!(label, ?threshold, "state machine call exceeded threshold, still waiting for completion");
            call.await
        }
    }
}
