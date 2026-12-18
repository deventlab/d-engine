//! Embedded mode for d-engine - application-friendly API
//!
//! This module provides [`EmbeddedEngine`], a high-level wrapper around [`Node`]
//! that simplifies lifecycle management for embedded use cases.
//!
//! ```ignore
//! let engine = EmbeddedEngine::start("./data/my-app").await?;
//! engine.wait_ready(Duration::from_secs(5)).await?;
//! let client = engine.client();
//! engine.stop().await?;
//! // Lifecycle managed automatically
//! ```
//!
//! Need a custom storage engine or state machine? Use [`EmbeddedEngine::start_custom`]
//! instead of `start`/`start_with`.
//!
//! # Application Responsibilities in Multi-Node Deployments
//!
//! EmbeddedEngine provides **cluster state APIs** but does NOT handle request routing.
//! Applications are responsible for handling follower write requests.
//!
//! ## What EmbeddedEngine Provides
//!
//! - `is_leader()` - Check if current node is leader
//! - `leader_info()` - Get leader ID and term
//! - `EmbeddedClient` returns `NotLeader` error on follower writes
//! - Zero-overhead in-process communication (<0.1ms)
//!
//! ## What Applications Must Handle
//!
//! - Request routing (follower → leader forwarding)
//! - Load balancing across nodes
//! - Health check endpoints for load balancers
//!
//! ## Integration Patterns
//!
//! ### Pattern 1: Load Balancer Health Checks (Recommended for HA)
//!
//! **Application provides HTTP health check endpoints:**
//! ```ignore
//! use axum::{Router, routing::get, http::StatusCode};
//!
//! // Health check endpoint for load balancer (e.g. HAProxy)
//! async fn health_primary(engine: Arc<EmbeddedEngine>) -> StatusCode {
//!     if engine.is_leader() {
//!         StatusCode::OK  // 200 - Load balancer routes writes here
//!     } else {
//!         StatusCode::SERVICE_UNAVAILABLE  // 503 - Load balancer skips this node
//!     }
//! }
//!
//! async fn health_replica(engine: Arc<EmbeddedEngine>) -> StatusCode {
//!     if !engine.is_leader() {
//!         StatusCode::OK  // 200 - Load balancer routes reads here
//!     } else {
//!         StatusCode::SERVICE_UNAVAILABLE  // 503
//!     }
//! }
//!
//! let app = Router::new()
//!     .route("/primary", get(health_primary))  // For write traffic
//!     .route("/replica", get(health_replica)); // For read traffic
//!
//! axum::Server::bind(&"0.0.0.0:8008".parse()?)
//!     .serve(app.into_make_service())
//!     .await?;
//! ```
//!
//! ### Pattern 2: Pre-check Before Write (Simple)
//!
//! **Application checks leadership before handling writes:**
//! ```ignore
//! async fn handle_write_request(engine: &EmbeddedEngine, key: Vec<u8>, value: Vec<u8>) -> Result<()> {
//!     if !engine.is_leader() {
//!         // Return HTTP 503 to client
//!         return Err("Not leader, please retry on another node");
//!     }
//!
//!     // Safe to write (this node is leader)
//!     engine.client().put(key, value).await?;
//!     Ok(())
//! }
//! ```
//!
//! ### Pattern 3: HTTP 307 Redirect (Alternative)
//!
//! **Application returns redirect to leader:**
//! ```ignore
//! async fn handle_write_request(engine: &EmbeddedEngine) -> Response {
//!     match engine.client().put(key, value).await {
//!         Ok(_) => Response::ok(),
//!         Err(LocalClientError::NotLeader { leader_address: Some(addr), .. }) => {
//!             // Redirect client to leader
//!             Response::redirect_307(addr)
//!         }
//!         Err(e) => Response::error(e),
//!     }
//! }
//! ```
//!
//! ## Design Philosophy
//!
//! **Why doesn't EmbeddedEngine auto-forward writes?**
//!
//! 1. **Preserves zero-overhead guarantee** - Auto-forwarding requires gRPC client (adds
//!    network/serialization)
//! 2. **Maintains simplicity** - No hidden network calls in "embedded" mode
//! 3. **Flexible deployment** - Applications choose load balancer health checks, HTTP redirect, or
//!    other strategies
//! 4. **Performance transparency** - Developers know exactly when network calls occur
//!
//! For auto-forwarding with gRPC overhead, use standalone mode with `GrpcClient`.

use std::fmt::Debug;
use std::sync::Arc;
use std::time::Duration;

#[cfg(feature = "dst")]
use d_engine_core::RaftProbe;
#[cfg(feature = "dst")]
use d_engine_core::Transport;

use d_engine_core::TypeConfig;
use tokio::sync::Mutex;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tracing::error;
use tracing::info;

use super::embedded_client::EmbeddedClient;
use crate::Node;
use crate::Result;
use crate::StateMachine;
use crate::StorageEngine;
use crate::node::NodeBuilder;

struct Inner {
    node_handle: Mutex<Option<JoinHandle<Result<()>>>>,
    shutdown_tx: watch::Sender<()>,
    client: Arc<EmbeddedClient>,
    leader_elected_rx: watch::Receiver<Option<crate::LeaderInfo>>,
    membership_rx: watch::Receiver<d_engine_core::MembershipSnapshot>,
    is_stopped: Mutex<bool>,
    node_id: u32,
}

/// Embedded d-engine with automatic lifecycle management.
///
/// **Thread-safe**: Clone and share across threads freely.
/// All methods use `&self` - safe to call from multiple contexts.
///
/// Provides high-level KV API for embedded usage:
/// - `start()` / `start_with()` - Initialize and spawn node
/// - `wait_ready()` - Wait for leader election
/// - `client()` - Get embedded client
/// - `stop()` - Graceful shutdown
///
/// # Example
/// ```ignore
/// use d_engine::EmbeddedEngine;
/// use std::time::Duration;
///
/// let engine = EmbeddedEngine::start("./data/my-app").await?;
/// engine.wait_ready(Duration::from_secs(5)).await?;
///
/// let client = engine.client();
/// client.put(b"key", b"value").await?;
///
/// engine.stop().await?;
/// ```
pub struct EmbeddedEngine {
    inner: Arc<Inner>,
}

impl Clone for EmbeddedEngine {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

// ─── RocksDB default start ───────────────────────────────────────────────────

#[cfg(feature = "rocksdb")]
impl EmbeddedEngine {
    /// Start engine with an explicit data directory.
    ///
    /// The directory is created automatically if it does not exist.
    /// If it already contains data the engine opens it in place (idempotent).
    ///
    /// # Example
    /// ```ignore
    /// let engine = EmbeddedEngine::start("./data/my-app").await?;
    /// engine.wait_ready(Duration::from_secs(5)).await?;
    /// ```
    pub async fn start(data_dir: impl AsRef<std::path::Path>) -> Result<Self> {
        let config = d_engine_core::RaftNodeConfig::new()?.validate()?;
        let data_dir = crate::node::DataDir::new(data_dir.as_ref())?;
        // Lock before touching storage — otherwise two racing processes both
        // get partway into opening the same RocksDB directory before either
        // one even checks this lock.
        let data_dir_lock = crate::node::DataDirLock::acquire(data_dir.as_path())?;

        info!(
            "Starting embedded engine with RocksDB at {:?}",
            data_dir.as_path()
        );
        let (storage, sm) = crate::open_rocksdb(data_dir.as_path())?;

        Self::start_node_inner(
            data_dir.as_path().to_path_buf(),
            Some(data_dir_lock),
            Arc::new(storage),
            sm,
            config,
        )
        .await
    }

    /// Start engine with an explicit data directory plus a config file for
    /// everything else (topology, timeouts, network — not data_dir; a
    /// `[cluster] data_dir` entry in the file, if present, is ignored).
    ///
    /// # Example
    /// ```ignore
    /// let engine = EmbeddedEngine::start_with("./data/my-app", "config/node1.toml").await?;
    /// ```
    pub async fn start_with(
        data_dir: impl AsRef<std::path::Path>,
        config_path: impl AsRef<std::path::Path>,
    ) -> Result<Self> {
        let path_str = config_path
            .as_ref()
            .to_str()
            .ok_or_else(|| crate::Error::Fatal("config path is not valid UTF-8".into()))?;

        let config = d_engine_core::RaftNodeConfig::new()?
            .with_override_config(path_str)?
            .validate()?;
        let data_dir = crate::node::DataDir::new(data_dir.as_ref())?;
        let data_dir_lock = crate::node::DataDirLock::acquire(data_dir.as_path())?;

        info!(
            "Starting embedded engine with RocksDB at {:?}",
            data_dir.as_path()
        );
        let (storage, sm) = crate::open_rocksdb(data_dir.as_path())?;

        // start_node_inner directly, not start_custom — config is
        // already loaded/validated here, and the lock is already held;
        // start_custom would re-parse config_path again for no benefit and
        // can't accept a pre-acquired lock anyway.
        Self::start_node_inner(
            data_dir.as_path().to_path_buf(),
            Some(data_dir_lock),
            Arc::new(storage),
            sm,
            config,
        )
        .await
    }
}

// ─── Custom SE/SM: start_custom + start_node ─────────────────────────────────

impl EmbeddedEngine {
    /// Starts the engine with a custom storage engine and state machine.
    ///
    /// `data_dir` is required and explicit — `config_path` is only for
    /// non-path settings (node_id, cluster topology, timeouts, etc.); any
    /// `data_dir` entry in the config file is ignored.
    ///
    /// d-engine's data_dir lock only protects d-engine's own files.
    /// `storage_engine`/`state_machine` are constructed by the caller;
    /// their concurrency safety is the caller's responsibility.
    ///
    /// # Arguments
    /// - `data_dir`: root directory for this node's persistent state
    /// - `storage_engine`: custom storage engine implementation
    /// - `state_machine`: custom state machine implementation
    /// - `config_path`: optional config file for non-path settings
    ///
    /// # Reading your data directly
    ///
    /// The engine takes `state_machine` and owns it from then on, so you can't use it afterwards.
    /// If your app reads the data itself, keep your own handle to the storage before you hand the
    /// state machine over: open the database, give the state machine one handle and keep a clone
    /// (an LMDB `Env`, a sled `Db`, an `Arc<rocksdb::DB>`).
    ///
    /// When a node falls far behind, the engine replaces all of its data with a snapshot by
    /// calling `apply_snapshot_from_file`. Write the snapshot into the database your handle
    /// points to, for example by clearing it and copying the snapshot in. Don't switch the state
    /// machine to a newly opened database: your handle would still point at the old one and keep
    /// returning old data, with no error.
    ///
    /// Reads through your local handle don't go through d-engine, so they may miss the newest
    /// writes.
    ///
    /// # Example
    /// ```ignore
    /// let db = MyDb::open("./data/my-node/sm")?;        // a handle that is cheap to clone
    /// let sm = MyStateMachine::new(db.clone());         // the state machine gets one
    /// let storage = Arc::new(MyStorage::new("./data/my-node/log")?);
    /// let engine = EmbeddedEngine::start_custom("./data/my-node", storage, sm, None).await?;
    /// let value = db.get(b"key")?;                       // you keep the other
    /// ```
    pub async fn start_custom<SE, SM>(
        data_dir: impl AsRef<std::path::Path>,
        storage_engine: Arc<SE>,
        state_machine: SM,
        config_path: Option<&str>,
    ) -> Result<Self>
    where
        SE: StorageEngine + Debug + 'static,
        SM: StateMachine + Debug + 'static,
    {
        let node_config = if let Some(path) = config_path {
            d_engine_core::RaftNodeConfig::default().with_override_config(path)?
        } else {
            d_engine_core::RaftNodeConfig::new()?
        };
        let node_config = node_config.validate()?;

        Self::start_node(data_dir, storage_engine, state_machine, node_config).await
    }

    /// Start engine with custom storage, state machine, and programmatic config.
    ///
    /// For library wrappers that build their own config layer and
    /// translate to `RaftNodeConfig` in Rust — no config file required.
    /// Same lock scope as [`start_custom`](Self::start_custom) — see its doc.
    pub async fn start_node<SE, SM>(
        data_dir: impl AsRef<std::path::Path>,
        storage_engine: Arc<SE>,
        state_machine: SM,
        node_config: d_engine_core::RaftNodeConfig,
    ) -> Result<Self>
    where
        SE: StorageEngine + Debug + 'static,
        SM: StateMachine + Debug + 'static,
    {
        Self::start_node_inner(
            data_dir.as_ref().to_path_buf(),
            None,
            storage_engine,
            state_machine,
            node_config,
        )
        .await
    }

    async fn start_node_inner<SE, SM>(
        data_dir: std::path::PathBuf,
        data_dir_lock: Option<crate::node::DataDirLock>,
        storage_engine: Arc<SE>,
        state_machine: SM,
        node_config: d_engine_core::RaftNodeConfig,
    ) -> Result<Self>
    where
        SE: StorageEngine + Debug + 'static,
        SM: StateMachine + Debug + 'static,
    {
        info!("Starting embedded d-engine");
        d_engine_core::init_clock();

        let (shutdown_tx, shutdown_rx) = watch::channel(());

        let mut builder = NodeBuilder::init(data_dir, node_config.validate()?, shutdown_rx)
            .storage_engine(storage_engine)
            .state_machine(state_machine);
        if let Some(lock) = data_dir_lock {
            builder = builder.data_dir_lock(lock);
        } else {
            tracing::warn!(
                "storage_engine/state_machine were built before d-engine's data_dir \
                 lock — their concurrency safety is the caller's responsibility"
            );
        }
        let node = builder.start().await?;
        Ok(Self::run_node(node, shutdown_tx))
    }

    /// Starts a node that talks to its peers through `transport` instead of gRPC.
    ///
    /// No port is bound and no RPC server runs. The caller delivers every message sent to
    /// this node into the returned sender, the way the gRPC service does. The returned probe
    /// shows the node's commit index and role, as of its last Raft loop iteration.
    ///
    /// Internal to the deterministic simulation tests (feature `dst`); not a public API.
    #[cfg(feature = "dst")]
    #[doc(hidden)]
    pub async fn start_with_transport<SE, SM, TR>(
        data_dir: impl AsRef<std::path::Path>,
        storage_engine: Arc<SE>,
        state_machine: SM,
        transport: TR,
        seed: u64,
        node_config: d_engine_core::RaftNodeConfig,
    ) -> Result<(
        Self,
        tokio::sync::mpsc::Sender<d_engine_core::InboundEvent>,
        Arc<RaftProbe>,
    )>
    where
        SE: StorageEngine + Debug + 'static,
        SM: StateMachine + Debug + 'static,
        TR: Transport + Debug + 'static,
    {
        info!("Starting embedded d-engine");
        d_engine_core::init_clock();

        let (shutdown_tx, shutdown_rx) = watch::channel(());

        let node = NodeBuilder::init(data_dir.as_ref(), node_config.validate()?, shutdown_rx)
            .storage_engine(storage_engine)
            .state_machine(state_machine)
            .transport(transport)
            .seed(seed)
            .build()
            .await?
            .node
            .ok_or_else(|| {
                d_engine_core::SystemError::NodeStartFailed(
                    "node build failed unexpectedly".to_string(),
                )
            })?;

        let inbound = node.event_tx.clone();
        let probe = node.raft_core.lock().await.probe();
        Ok((Self::run_node(node, shutdown_tx), inbound, probe))
    }

    /// Spawns the built node's Raft loop and wraps the node in an engine handle.
    fn run_node<T: TypeConfig>(
        node: Arc<Node<T>>,
        shutdown_tx: watch::Sender<()>,
    ) -> Self {
        let leader_elected_rx = node.leader_change_notifier();
        let membership_rx = node.membership_change_notifier();

        // Reads go through the ReadActor, the only holder of the state machine besides the
        // Raft loop and the apply worker, so the engine controls when it is dropped.
        let read_handle = node.read_handle.clone();

        let client = {
            let base = EmbeddedClient::new_internal(
                node.event_tx.clone(),
                read_handle,
                node.node_id,
                Duration::from_millis(node.node_config.raft.general_raft_timeout_duration_in_ms),
            );

            #[cfg(feature = "watch")]
            let base = {
                let mut c = base;
                if let Some(registry) = &node.watch_registry {
                    c = c.with_watch_registry(registry.clone());
                }
                c
            };

            Arc::new(base)
        };

        let node_id = node.node_id();

        let node_handle = tokio::spawn(async move {
            if let Err(e) = node.run().await {
                error!("Node run error: {:?}", e);
                Err(e)
            } else {
                Ok(())
            }
        });

        info!("Embedded d-engine started successfully");

        Self {
            inner: Arc::new(Inner {
                node_handle: Mutex::new(Some(node_handle)),
                shutdown_tx,
                client,
                leader_elected_rx,
                membership_rx,
                is_stopped: Mutex::new(false),
                node_id,
            }),
        }
    }
}

// ─── General API  ────────────────────────────────────────────

impl EmbeddedEngine {
    /// Wait until the cluster is ready to serve requests.
    ///
    /// Blocks until a leader has been elected **and** its no-op entry is committed
    /// by a majority of nodes (Raft §8). Only at this point is the leader guaranteed
    /// to be aware of all previously committed entries and safe to serve reads and writes.
    ///
    /// Event-driven notification (no polling), <1ms latency after noop commit.
    ///
    /// # Timeout Guidelines
    ///
    /// **Single-node mode** (most common for development):
    /// - Typical: <100ms (near-instant election)
    /// - Recommended: `Duration::from_secs(3)`
    ///
    /// **Multi-node HA cluster** (production):
    /// - Typical: 1-3s (depends on network latency and `general_raft_timeout_duration_in_ms`)
    /// - Recommended: `Duration::from_secs(10)`
    ///
    /// **Special cases**:
    /// - Health checks: `Duration::from_secs(3)` (fail fast if cluster unhealthy)
    /// - Startup scripts: `Duration::from_secs(30)` (allow time for cluster stabilization)
    /// - Development/testing: `Duration::from_secs(5)` (balance between speed and reliability)
    ///
    /// # Returns
    /// - `Ok(LeaderInfo)` - Leader elected successfully
    /// - `Err(...)` - Timeout or cluster unavailable
    ///
    /// # Example
    /// ```ignore
    /// // Single-node development
    /// let engine = EmbeddedEngine::start("./data/my-app").await?;
    /// let leader = engine.wait_ready(Duration::from_secs(3)).await?;
    ///
    /// // Multi-node production
    /// let engine = EmbeddedEngine::start_with("./data/node1", "cluster.toml").await?;
    /// let leader = engine.wait_ready(Duration::from_secs(10)).await?;
    /// println!("Leader elected: {} (term {})", leader.leader_id, leader.term);
    /// ```
    pub async fn wait_ready(
        &self,
        timeout: std::time::Duration,
    ) -> Result<crate::LeaderInfo> {
        let mut rx = self.inner.leader_elected_rx.clone();

        tokio::time::timeout(timeout, async {
            // Check current value first (leader may already be elected)
            if let Some(info) = rx.borrow().as_ref() {
                info!(
                    "Leader already elected: {} (term {})",
                    info.leader_id, info.term
                );
                return Ok(*info);
            }

            loop {
                // Wait for leader election event (event-driven, no polling)
                let _ = rx.changed().await;

                // Check if a leader is elected
                if let Some(info) = rx.borrow().as_ref() {
                    info!("Leader elected: {} (term {})", info.leader_id, info.term);
                    return Ok(*info);
                }
            }
        })
        .await
        .map_err(|_| crate::Error::Fatal("Leader election timeout".to_string()))?
    }

    /// Subscribe to leader change notifications.
    ///
    /// Returns a receiver that will be notified whenever:
    /// - First leader is elected
    /// - Leader changes (re-election)
    /// - No leader exists (during election)
    ///
    /// # Performance
    /// Event-driven notification (no polling), <1ms latency
    ///
    /// # Example
    /// ```ignore
    /// let mut leader_rx = engine.leader_change_notifier();
    /// tokio::spawn(async move {
    ///     while leader_rx.changed().await.is_ok() {
    ///         match leader_rx.borrow().as_ref() {
    ///             Some(info) => println!("Leader: {} (term {})", info.leader_id, info.term),
    ///             None => println!("No leader"),
    ///         }
    ///     }
    /// });
    /// ```
    pub fn leader_change_notifier(&self) -> watch::Receiver<Option<crate::LeaderInfo>> {
        self.inner.leader_elected_rx.clone()
    }

    /// Subscribe to committed membership change notifications.
    ///
    /// Returns a `watch::Receiver` that fires whenever a `ConfChange` entry
    /// (node join, removal, or learner promotion) is committed by a majority.
    ///
    /// All nodes — leader, follower, and learner — fire the notification because
    /// every node applies a committed config change through the same delivery path
    /// (`dispatch_committed`).
    ///
    /// The first `borrow()` returns the current membership state immediately
    /// without waiting for a change.
    ///
    /// ## Distinguishing this from other notifiers
    ///
    /// - [`Self::leader_change_notifier`]: fires on leader election changes, **not** membership
    ///   changes
    /// - [`Self::wait_ready`]: resolves when a leader is elected and the cluster is ready, **not**
    ///   membership changes
    ///
    /// ## Usage
    /// ```ignore
    /// let mut rx = engine.watch_membership();
    /// while rx.changed().await.is_ok() {
    ///     let snapshot = rx.borrow_and_update().clone();
    ///     // snapshot.members — current voters
    ///     // snapshot.learners — current non-voting learners
    ///     // snapshot.committed_index — idempotency key
    ///     scheduler.on_membership_changed(snapshot).await;
    /// }
    /// ```
    pub fn watch_membership(&self) -> watch::Receiver<d_engine_core::MembershipSnapshot> {
        self.inner.membership_rx.clone()
    }

    /// Returns true if the current node is the Raft leader.
    ///
    /// # Use Cases
    /// - Load balancer health checks (e.g. HAProxy `/primary` endpoint returning HTTP 200/503)
    /// - Prevent write requests to followers before they fail
    /// - Application-level request routing decisions
    ///
    /// # Performance
    /// Zero-cost operation (reads cached leader state from watch channel)
    ///
    /// # Example
    /// ```ignore
    /// // Load balancer health check endpoint
    /// #[get("/primary")]
    /// async fn health_primary(engine: &EmbeddedEngine) -> StatusCode {
    ///     if engine.is_leader() {
    ///         StatusCode::OK  // Routes writes here
    ///     } else {
    ///         StatusCode::SERVICE_UNAVAILABLE
    ///     }
    /// }
    ///
    /// // Application request handler
    /// if engine.is_leader() {
    ///     client.put(key, value).await?;
    /// } else {
    ///     return Err("Not leader, write rejected");
    /// }
    /// ```
    pub fn is_leader(&self) -> bool {
        self.inner
            .leader_elected_rx
            .borrow()
            .as_ref()
            .map(|info| info.leader_id == self.inner.node_id)
            .unwrap_or(false)
    }

    /// Returns current leader information if available.
    ///
    /// # Returns
    /// - `Some(LeaderInfo)` if a leader is elected (includes leader_id and term)
    /// - `None` if no leader exists (during election or network partition)
    ///
    /// # Use Cases
    /// - Monitoring dashboards showing cluster state
    /// - Debugging leader election issues
    /// - Logging cluster topology changes
    ///
    /// # Example
    /// ```ignore
    /// if let Some(info) = engine.leader_info() {
    ///     println!("Leader: {} (term {})", info.leader_id, info.term);
    /// } else {
    ///     println!("No leader elected, cluster unavailable");
    /// }
    /// ```
    pub fn leader_info(&self) -> Option<crate::LeaderInfo> {
        *self.inner.leader_elected_rx.borrow()
    }

    /// Get a reference to the local KV client.
    ///
    /// The client is available immediately after `start()`,
    /// but requests will only succeed after `wait_ready()` completes.
    ///
    /// # Example
    /// ```ignore
    /// let engine = EmbeddedEngine::start("./data/my-app").await?;
    /// engine.wait_ready(Duration::from_secs(5)).await?;
    /// let client = engine.client();
    /// client.put(b"key", b"value").await?;
    /// ```
    pub fn client(&self) -> Arc<EmbeddedClient> {
        Arc::clone(&self.inner.client)
    }

    /// Stop the embedded d-engine gracefully (idempotent).
    ///
    /// This method:
    /// 1. Sends shutdown signal to node
    /// 2. Waits for node.run() to complete
    /// 3. Propagates any errors from node execution
    ///
    /// Safe to call multiple times - subsequent calls are no-ops.
    ///
    /// # Errors
    /// Returns error if node encountered issues during shutdown.
    ///
    /// # Example
    /// ```ignore
    /// engine.stop().await?;
    /// engine.stop().await?;  // No-op, returns Ok(())
    /// ```
    pub async fn stop(&self) -> Result<()> {
        let mut is_stopped = self.inner.is_stopped.lock().await;
        if *is_stopped {
            return Ok(());
        }

        info!("Stopping embedded d-engine");

        // Send shutdown signal to Raft node
        let _ = self.inner.shutdown_tx.send(());

        // Wait for node task to complete
        let mut handle_guard = self.inner.node_handle.lock().await;
        if let Some(handle) = handle_guard.take() {
            match handle.await {
                Ok(result) => {
                    info!("Embedded d-engine stopped successfully");
                    *is_stopped = true;
                    result
                }
                Err(e) => {
                    error!("Node task panicked: {:?}", e);
                    *is_stopped = true;
                    Err(crate::Error::Fatal(format!("Node task panicked: {e}")))
                }
            }
        } else {
            *is_stopped = true;
            Ok(())
        }
    }

    /// Check if the engine has been stopped.
    ///
    /// # Example
    /// ```ignore
    /// if engine.is_stopped() {
    ///     println!("Engine is stopped");
    /// }
    /// ```
    pub async fn is_stopped(&self) -> bool {
        *self.inner.is_stopped.lock().await
    }

    /// Returns the unique identifier for this Raft node.
    pub fn node_id(&self) -> u32 {
        self.inner.node_id
    }
}

impl Drop for EmbeddedEngine {
    fn drop(&mut self) {
        // Warn if stop() was not called
        if let Ok(handle) = self.inner.node_handle.try_lock()
            && let Some(h) = &*handle
            && !h.is_finished()
        {
            error!("EmbeddedEngine dropped without calling stop() - background task may leak");
        }
    }
}

#[cfg(test)]
#[path = "embedded_test/mod.rs"]
mod tests;
