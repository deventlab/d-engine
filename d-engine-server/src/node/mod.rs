//! Raft node container and lifecycle management.
//!
//! The [`Node`] struct acts as a host for a Raft consensus participant,
//! coordinating between the core protocol implementation (provided by `d-engine-core`)
//! and external subsystems:
//!
//! ## Key Responsibilities
//! - Manages the Raft finite state machine lifecycle
//! - Maintains node readiness state for cluster coordination
//! - Executes the main event processing loop inside Raft
//!
//! Built internally by the crate — application code never constructs a
//! [`Node`] directly. Use [`crate::EmbeddedEngine`] or
//! [`crate::StandaloneEngine`] instead.

mod builder;
pub(crate) use builder::*;

mod leader_notifier;
pub(crate) use leader_notifier::*;

#[doc(hidden)]
mod type_config;
use tracing::error;
use tracing::info;
#[doc(hidden)]
pub use type_config::*;

mod data_dir;
pub(crate) use data_dir::DataDir;

mod dir_lock;
pub(crate) use dir_lock::DataDirLock;

#[cfg(test)]
mod test_helpers;

use std::fmt::Debug;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;

use d_engine_core::InboundEvent;
use d_engine_core::Membership;
use d_engine_core::Raft;
use d_engine_core::RaftNodeConfig;
use d_engine_core::ReadLease;
use d_engine_core::Result;
use d_engine_core::SmWorkerHandle;
use d_engine_core::Transport;
use d_engine_core::TypeConfig;
use d_engine_core::alias::MOF;
use d_engine_core::alias::TROF;
#[cfg(feature = "watch")]
use d_engine_core::watch::WatchRegistry;
use tokio::sync::Mutex;
use tokio::sync::mpsc;
use tokio::sync::watch;

/// Raft consensus node
///
/// Represents a single node participating in a Raft cluster.
/// Coordinates protocol execution, storage, and networking.
///
/// Built internally — never constructed directly. Use
/// [`EmbeddedEngine`](crate::EmbeddedEngine) or
/// [`StandaloneEngine`](crate::StandaloneEngine) to start a node.
pub struct Node<T>
where
    T: TypeConfig,
{
    pub(crate) node_id: u32,
    pub(crate) raft_core: Arc<Mutex<Raft<T>>>,

    // Cluster Membership
    pub(crate) membership: Arc<MOF<T>>,

    /// The same transport the Raft core sends through; used at startup to probe and
    /// pre-connect peers.
    pub(crate) transport: Arc<TROF<T>>,

    // Network & Storage events, (copied from Raft)
    // TODO: find a better solution
    pub(crate) event_tx: mpsc::Sender<InboundEvent>,

    // Client commands (drain-driven)
    pub(crate) cmd_tx: mpsc::Sender<d_engine_core::ClientCmd>,

    pub(crate) ready: AtomicBool,

    /// Notifies when RPC server is ready to accept requests
    pub(crate) rpc_ready_tx: watch::Sender<bool>,

    /// Notifies when leader is elected (includes leader changes)
    pub(crate) leader_notifier: LeaderNotifier,

    /// Current membership snapshot; fires on every committed ConfChange.
    pub(crate) membership_rx: watch::Receiver<crate::membership::MembershipSnapshot>,

    /// Raft node config
    pub(crate) node_config: Arc<RaftNodeConfig>,

    /// Optional watch registry for watcher registration
    /// When None, watch functionality is disabled
    #[cfg(feature = "watch")]
    pub(crate) watch_registry: Option<Arc<WatchRegistry>>,

    /// Watch dispatcher task handle (keeps dispatcher alive)
    #[cfg(feature = "watch")]
    pub(crate) _watch_dispatcher_handle: Option<tokio::task::JoinHandle<()>>,

    /// State machine worker (dedicated OS thread). Started by `run()` and stopped there, so
    /// its `Arc<SM>` is released before `run()` returns.
    pub(crate) sm_worker: SmWorkerHandle<T>,

    /// ReadActor task handle. Aborted in run() after sm_worker exits so that the
    /// `Arc<SM>` (and any exclusive resources the storage backend holds) is
    /// released before run() returns.
    pub(crate) read_actor_handle: std::sync::Mutex<Option<tokio::task::JoinHandle<()>>>,

    /// gRPC server task handle. tonic's graceful shutdown waits indefinitely for
    /// long-lived streams (the Raft replication bidi stream never ends on its own)
    pub(crate) rpc_server_handle: std::sync::Mutex<Option<tokio::task::JoinHandle<()>>>,

    /// Shutdown signal for graceful termination
    pub(crate) shutdown_signal: watch::Receiver<()>,

    /// Read lease — same Arc as the one inside SharedState, exposed for EmbeddedClient.
    pub(crate) read_lease: Arc<ReadLease>,

    /// Explicit runtime identity — the data_dir this process owns. Same value
    /// used to acquire `_data_dir_lock`. No consumers yet; kept for future
    /// runtime introspection (e.g. exposing the active data_dir to callers).
    pub(crate) _data_dir: DataDir,

    /// Exclusive lock on this node's data_dir, held for the process lifetime.
    /// Released automatically when the last `Arc<Node<T>>` is dropped.
    pub(crate) _data_dir_lock: DataDirLock,

    /// Fast-path read routing. Always set; `read_tx = None` means no ReadActor.
    pub(crate) read_handle: crate::api::ReadHandle,
}

impl<T> Debug for Node<T>
where
    T: TypeConfig,
{
    fn fmt(
        &self,
        f: &mut std::fmt::Formatter<'_>,
    ) -> std::fmt::Result {
        f.debug_struct("Node").field("node_id", &self.node_id).finish()
    }
}
impl<T> Node<T>
where
    T: TypeConfig,
{
    /// Starts and runs the Raft node's main execution loop.
    ///
    /// # Workflow
    /// Strategy-based bootstrap depending on node type:
    /// - **Learner**: Skip cluster ready check, join cluster after warmup
    /// - **Voter**: Wait for cluster ready, then warmup connections
    ///
    /// Both paths converge to the inbound event processing loop.
    ///
    /// # Errors
    /// Returns `Err` if the state machine worker cannot be started (no Tokio runtime, or the OS
    /// refuses a thread), a bootstrap step fails, or Raft execution fails. The components `run()`
    /// owns are stopped before it returns in every one of these cases.
    ///
    /// # Example
    /// ```ignore
    /// let node = Node::new(...);
    /// tokio::spawn(async move {
    ///     node.run().await.expect("Node execution failed");
    /// });
    /// ```
    pub async fn run(&self) -> Result<()> {
        let result = self.serve().await;
        self.stop_components().await;
        result
    }

    /// Starts the state machine worker, bootstraps, then runs the Raft loop until it ends.
    async fn serve(&self) -> Result<()> {
        self.sm_worker.start()?;
        let mut shutdown_signal = self.shutdown_signal.clone();
        shutdown_signal.borrow_and_update();

        // Strategy pattern: bootstrap based on node type
        if self.node_config.is_learner() {
            self.run_as_learner(&mut shutdown_signal).await?;
        } else {
            self.run_as_voter(&mut shutdown_signal).await?;
        }

        // Start Raft main loop.
        // Note: IO thread is closed inside Raft::run() on shutdown before returning.
        self.start_raft_loop().await
    }

    /// Stops what `run()` owns, in reverse startup order. Runs on every exit path of `serve()`,
    /// so it must not fail: problems are logged and shutdown continues.
    async fn stop_components(&self) {
        // Bounded wait for graceful shutdown, then force-abort — the replication
        // bidi stream never ends on its own (#438).
        let rpc_handle = self.rpc_server_handle.lock().unwrap().take();
        if let Some(mut rpc_handle) = rpc_handle {
            let finished_in_time =
                tokio::time::timeout(Duration::from_millis(200), &mut rpc_handle).await.is_ok();

            if !finished_in_time {
                rpc_handle.abort();
                let _ = rpc_handle.await;
            }
        }

        // Stop the read path first: the state machine worker closes the state machine as its last
        // act, and the engine calls nothing on a state machine after `close()` has started. Reads
        // that arrive during shutdown fail instead of reaching a state machine that is closing.
        let ra_handle = self.read_actor_handle.lock().unwrap().take();
        if let Some(ra_handle) = ra_handle {
            ra_handle.abort();
            let _ = ra_handle.await;
        }

        // Then stop the sm worker, so its Arc<SM> clone is dropped before we return, letting the
        // storage backend release any exclusive resources it holds.
        let timeout =
            Duration::from_millis(self.node_config.raft.state_machine.shutdown_apply_timeout_ms);
        if let Err(e) = self.sm_worker.stop_and_join(timeout).await {
            error!(
                "state machine worker did not stop cleanly: {e}; shutting down anyway, \
                 committed entries may be unapplied until restart"
            );
        }
    }

    /// Learner bootstrap: skip cluster ready check, join after warmup.
    async fn run_as_learner(
        &self,
        shutdown: &mut watch::Receiver<()>,
    ) -> Result<()> {
        info!("Learner node bootstrap initiated");

        // Set RPC ready immediately (no cluster wait needed)
        self.set_rpc_ready(true);

        // Warm up connections
        self.warmup_with_shutdown(shutdown).await?;

        // Join cluster as learner
        let raft = self.raft_core.lock().await;
        info!(%self.node_config.cluster.node_id, "Learner joining cluster");
        raft.join_cluster().await?;
        drop(raft); // Release lock before entering main loop

        Ok(())
    }

    /// Voter bootstrap: wait for cluster ready, then warmup.
    async fn run_as_voter(
        &self,
        shutdown: &mut watch::Receiver<()>,
    ) -> Result<()> {
        info!("Voter node bootstrap initiated");

        // Wait for cluster ready
        let startup_quorum_timeout = self.node_config.raft.membership.startup_quorum_timeout;
        tokio::select! {
            result = tokio::time::timeout(
                startup_quorum_timeout,
                self.transport.check_cluster_is_ready(self.membership.voters()),
            ) => {
                match result {
                    Ok(inner) => inner?,
                    Err(_) => {
                        return Err(crate::Error::Fatal(format!(
                            "Cluster not ready after {startup_quorum_timeout:?} — quorum unreachable at startup"
                        )));
                    }
                }
            }
            _ = shutdown.changed() => {
                info!("Shutdown during cluster ready check");
                return Ok(());
            }
        }

        // Set RPC ready after cluster is healthy
        self.set_rpc_ready(true);

        // Warm up connections
        self.warmup_with_shutdown(shutdown).await
    }

    /// Warm up peer connections with shutdown handling.
    async fn warmup_with_shutdown(
        &self,
        shutdown: &mut watch::Receiver<()>,
    ) -> Result<()> {
        tokio::select! {
            result = self.transport.pre_warm_connections(self.membership.replication_peers()) => result?,
            _ = shutdown.changed() => {
                info!("Shutdown during connection warmup");
                return Ok(());
            }
        }
        Ok(())
    }

    /// Start Raft main loop.
    async fn start_raft_loop(&self) -> Result<()> {
        let mut raft = self.raft_core.lock().await;
        raft.run().await
    }

    /// Marks the node's RPC server as ready to accept requests.
    ///
    /// # Parameters
    /// - `is_ready`: When `true`, marks RPC server as ready. When `false`, marks server as
    ///   temporarily unavailable.
    ///
    /// # Note
    /// This indicates the RPC server is listening, NOT that leader election is complete.
    /// Use `leader_change_notifier()` to wait for leader election.
    ///
    /// # Usage
    /// Called internally after RPC server starts and cluster health check passes.
    pub(crate) fn set_rpc_ready(
        &self,
        is_ready: bool,
    ) {
        info!("Set node RPC server ready: {}", is_ready);
        self.ready.store(is_ready, Ordering::SeqCst);
        // Notify waiters that RPC server is ready
        let _ = self.rpc_ready_tx.send(is_ready);
    }

    /// Checks if the node's RPC server is ready to accept requests.
    ///
    /// # Returns
    /// `true` if the RPC server is operational and listening,
    /// `false` otherwise.
    ///
    /// # Note
    /// This does NOT indicate leader election status. Use `leader_change_notifier()` for that.
    pub(crate) fn is_rpc_ready(&self) -> bool {
        self.ready.load(Ordering::Acquire)
    }

    /// Returns a receiver for leader change notifications.
    ///
    /// Subscribe to be notified when:
    /// - First leader is elected (initial election)
    /// - Leader changes (re-election)
    /// - No leader exists (during election)
    ///
    /// # Performance
    /// Event-driven notification, <1ms latency
    ///
    /// # Example
    /// ```ignore
    /// let mut leader_rx = node.leader_change_notifier();
    /// while leader_rx.changed().await.is_ok() {
    ///     if let Some(info) = leader_rx.borrow().as_ref() {
    ///         println!("Leader: {} (term {})", info.leader_id, info.term);
    ///     }
    /// }
    /// ```
    pub fn leader_change_notifier(&self) -> watch::Receiver<Option<crate::LeaderInfo>> {
        self.leader_notifier.subscribe()
    }

    /// Subscribe to committed membership change notifications.
    ///
    /// Returns a `watch::Receiver` that fires whenever a `ConfChange` entry
    /// commits.  The first `borrow()` returns the current membership state
    /// without waiting for a change.
    pub fn membership_change_notifier(
        &self
    ) -> watch::Receiver<crate::membership::MembershipSnapshot> {
        self.membership_rx.clone()
    }

    /// Returns this node's unique identifier.
    ///
    /// Useful for logging, metrics, and integrations that need to identify
    /// which Raft node is handling operations.
    pub fn node_id(&self) -> u32 {
        self.node_id
    }

    /// Returns a clone of the read lease handle.
    ///
    /// The returned `Arc<ReadLease>` is the same object held inside the Raft loop's
    /// `SharedState`. EmbeddedClient uses it to check lease validity without going
    /// through `cmd_tx`.
    pub fn read_lease(&self) -> Arc<ReadLease> {
        Arc::clone(&self.read_lease)
    }

    /// Returns the current Raft term from the hard state.
    /// Used to seed `EmbeddedClient::known_term` at startup.
    pub async fn current_term(&self) -> u64 {
        self.raft_core.lock().await.current_term()
    }
}

#[cfg(test)]
#[path = "node_test.rs"]
mod node_test;
