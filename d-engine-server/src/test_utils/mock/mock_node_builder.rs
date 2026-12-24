//! Mock node builder for fluent configuration of test Raft instances

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use d_engine_core::ElectionConfig;
use d_engine_core::InboundEvent;
use d_engine_core::InternalEvent;
use d_engine_core::MockElectionCore;
use d_engine_core::MockMembership;
use d_engine_core::MockPurgeExecutor;
use d_engine_core::MockRaftLog;
use d_engine_core::MockReplicationCore;
use d_engine_core::MockStateMachine;
use d_engine_core::MockStateMachineHandler;
use d_engine_core::MockStateMachineWriterOps;
use d_engine_core::MockTransport;
use d_engine_core::Raft;
use d_engine_core::RaftConfig;
use d_engine_core::RaftContext;
use d_engine_core::RaftCoreHandlers;
use d_engine_core::RaftLog;
use d_engine_core::RaftNodeConfig;
use d_engine_core::RaftRole;
use d_engine_core::RaftStorageHandles;
use d_engine_core::SignalParams;
use d_engine_core::SmWorkerHandle;
use d_engine_core::StateMachine;
use d_engine_core::StateMachineCommand;
use d_engine_core::StateMachineWorker;
use d_engine_core::follower_state::FollowerState;
use d_engine_core::mock_membership as mock_membership_fn;
use d_engine_proto::common::LogId;
use d_engine_proto::server::cluster::ClusterMembership;
use tokio::sync::Mutex;
use tokio::sync::mpsc;
use tokio::sync::watch;
use tracing::error;
use tracing::trace;

use super::MockTypeConfig;
use crate::Node;
use crate::network::grpc;
use crate::node::DataDirLock;
use crate::node::LeaderNotifier;
use d_engine_core::MembershipSnapshot;

/// Builder for constructing mock Raft components with customizable defaults
///
/// This builder provides a fluent API for creating test fixtures with
/// fine-grained control over individual Raft components.
///
/// # Example: Basic Usage
///
/// ```rust,ignore
/// use d_engine_server::test_utils::MockBuilder;
/// use tokio::sync::watch;
///
/// let (tx, rx) = watch::channel(());
/// let raft = MockBuilder::new(rx)
///     .id(1)
///     .build_raft();
/// ```
///
/// # Example: Custom Configuration
///
/// ```rust,ignore
/// use d_engine_server::test_utils::MockBuilder;
/// use tokio::sync::watch;
///
/// let (tx, rx) = watch::channel(());
/// let node = MockBuilder::new(rx)
///     .id(2)
///     .with_db_path("/tmp/test")
///     .turn_on_election(false)
///     .build_node();
/// ```
///
/// # Builder Methods
///
/// - `id()` - Set node ID
/// - `with_role()` - Set custom Raft role
/// - `with_raft_log()` - Use custom log implementation
/// - `with_state_machine()` - Use custom state machine
/// - `with_transport()` - Use custom transport
/// - `with_membership()` - Use custom membership handler
/// - `turn_on_election()` - Enable/disable election
///
/// # Building Variants
///
/// - `build_context()` - Build RaftContext only
/// - `build_raft()` - Build Raft instance (most common)
/// - `build_node()` - Build Node wrapper
/// - `build_node_with_rpc_server()` - Build Node with gRPC server
pub struct MockBuilder {
    /// Optional node ID (defaults to 1)
    pub id: Option<u32>,
    /// Optional initial Raft role
    pub role: Option<RaftRole<MockTypeConfig>>,
    /// Optional Raft log implementation
    pub raft_log: Option<MockRaftLog>,
    /// Optional state machine implementation
    pub state_machine: Option<Arc<MockStateMachine>>,
    /// Optional network transport
    pub transport: Option<MockTransport>,
    /// Optional membership handler
    pub membership: Option<Arc<MockMembership<MockTypeConfig>>>,
    /// Optional purge executor
    pub purge_executor: Option<MockPurgeExecutor>,
    /// Optional election handler
    pub election_handler: Option<MockElectionCore<MockTypeConfig>>,
    /// Optional replication handler
    pub replication_handler: Option<MockReplicationCore<MockTypeConfig>>,
    /// Optional state machine handler
    pub state_machine_handler: Option<Arc<MockStateMachineHandler<MockTypeConfig>>>,
    /// Optional state machine worker the built `Node` runs (defaults to an idle one)
    pub sm_worker: Option<SmWorkerHandle<MockTypeConfig>>,
    /// Queue of `sm_worker`: the Raft loop delivers committed entries here, so lifecycle tests
    /// see them reach the worker's writer instead of a channel nobody reads
    sm_queue: Option<mpsc::UnboundedSender<StateMachineCommand>>,
    /// Optional node configuration
    pub node_config: Option<RaftNodeConfig>,
    /// Optional election toggle (defaults to true)
    pub turn_on_election: Option<bool>,
    /// Shutdown signal for the Raft instance
    shutdown_signal: watch::Receiver<()>,

    /// Internal event channel sender
    pub(crate) event_tx: Option<mpsc::Sender<InboundEvent>>,
    /// Internal event channel receiver
    pub(crate) event_rx: Option<mpsc::Receiver<InboundEvent>>,

    /// Internal role change channel sender
    pub(crate) internal_event_tx: Option<mpsc::UnboundedSender<InternalEvent>>,
    /// Internal role change channel receiver
    pub(crate) internal_event_rx: Option<mpsc::UnboundedReceiver<InternalEvent>>,
}

impl MockBuilder {
    /// Create a new MockBuilder with default components
    ///
    /// All components are initially `None`, and will use mock defaults
    /// when building unless explicitly set.
    ///
    /// # Arguments
    ///
    /// * `shutdown_signal` - Watch receiver for graceful shutdown
    pub fn new(shutdown_signal: watch::Receiver<()>) -> Self {
        Self {
            id: None,
            role: None,
            raft_log: None,
            state_machine: None,
            transport: None,
            membership: None,
            purge_executor: None,
            election_handler: None,
            replication_handler: None,
            state_machine_handler: None,
            sm_worker: None,
            sm_queue: None,
            node_config: None,
            turn_on_election: None,
            shutdown_signal,

            internal_event_tx: None,
            internal_event_rx: None,
            event_tx: None,
            event_rx: None,
        }
    }

    /// Build a RaftContext with current configuration
    ///
    /// Returns the low-level Raft context for testing protocol logic.
    pub fn build_context(self) -> RaftContext<MockTypeConfig> {
        let (
            raft_log,
            state_machine,
            transport,
            election_handler,
            replication_handler,
            state_machine_handler,
            state_machine_commands,
            membership,
            purge_executor,
            node_config,
        ) = (
            Arc::new(self.raft_log.unwrap_or_else(mock_raft_log)),
            self.state_machine.unwrap_or_else(|| Arc::new(mock_state_machine())),
            Arc::new(self.transport.unwrap_or_else(mock_transport)),
            self.election_handler.unwrap_or_else(mock_election_core),
            self.replication_handler.unwrap_or_else(mock_replication_handler),
            self.state_machine_handler
                .unwrap_or_else(|| Arc::new(mock_state_machine_handler())),
            default_state_machine_commands(),
            self.membership.unwrap_or_else(|| Arc::new(mock_membership())),
            self.purge_executor.unwrap_or_else(mock_purge_exewcutor),
            self.node_config.unwrap_or_else(|| {
                RaftNodeConfig::new()
                    .expect("Should succeed to init RaftNodeConfig")
                    .validate()
                    .expect("Should succeed to validate RaftNodeConfig")
            }),
        );

        let storage = RaftStorageHandles {
            raft_log,
            state_machine,
        };
        let handlers = RaftCoreHandlers {
            election_handler,
            replication_handler,
            state_machine_handler,
            state_machine_commands,
            purge_executor: Arc::new(purge_executor),
        };
        mock_raft_context_internal(1, storage, transport, membership, handlers, node_config)
    }

    /// Build a Raft instance with current configuration
    ///
    /// This is the most commonly used build method. Returns a fully
    /// initialized Raft instance ready for testing.
    pub fn build_raft(self) -> Raft<MockTypeConfig> {
        let (internal_event_tx, internal_event_rx) = mpsc::unbounded_channel();
        let (event_tx, event_rx) = mpsc::channel(10);
        let (cmd_tx, cmd_rx) = mpsc::channel(1024);
        let (
            id,
            raft_log,
            state_machine,
            transport,
            election_handler,
            replication_handler,
            state_machine_handler,
            state_machine_commands,
            membership,
            purge_executor,
            node_config,
            internal_event_tx,
            internal_event_rx,
            event_tx,
            event_rx,
        ) = (
            self.id.unwrap_or(1),
            self.raft_log.unwrap_or_else(mock_raft_log),
            self.state_machine.unwrap_or_else(|| Arc::new(mock_state_machine())),
            self.transport.unwrap_or_else(mock_transport),
            self.election_handler.unwrap_or_else(mock_election_core),
            self.replication_handler.unwrap_or_else(mock_replication_handler),
            self.state_machine_handler
                .unwrap_or_else(|| Arc::new(mock_state_machine_handler())),
            self.sm_queue
                .map(d_engine_core::StateMachineCommandSender::new)
                .unwrap_or_else(default_state_machine_commands),
            self.membership.unwrap_or_else(|| Arc::new(mock_membership_fn())),
            self.purge_executor.unwrap_or_else(mock_purge_exewcutor),
            self.node_config.unwrap_or_else(|| {
                RaftNodeConfig::new()
                    .expect("Should succeed to init RaftNodeConfig")
                    .validate()
                    .expect("Should succeed to validate RaftNodeConfig")
            }),
            self.internal_event_tx.unwrap_or(internal_event_tx),
            self.internal_event_rx.unwrap_or(internal_event_rx),
            self.event_tx.unwrap_or(event_tx),
            self.event_rx.unwrap_or(event_rx),
        );
        trace!(node_config.raft.election.election_timeout_min, "build_raft");

        let election_config = {
            if self.turn_on_election.unwrap_or(true) {
                ElectionConfig {
                    election_timeout_min: 1,
                    election_timeout_max: 2,
                    ..node_config.raft.election
                }
            } else {
                node_config.raft.election
            }
        };
        let arc_node_config = Arc::new(RaftNodeConfig {
            raft: RaftConfig {
                election: election_config,
                ..node_config.raft
            },
            ..node_config
        });

        let role = self.role.unwrap_or(RaftRole::Follower(Box::new(FollowerState::new(
            id,
            arc_node_config.clone(),
            raft_log.load_hard_state().expect("Failed to load hard state"),
            Some(state_machine.last_applied().index),
            None,
        ))));

        Raft::new(
            id,
            role,
            RaftStorageHandles::<MockTypeConfig> {
                raft_log: Arc::new(raft_log),
                state_machine,
            },
            transport,
            RaftCoreHandlers::<MockTypeConfig> {
                election_handler,
                replication_handler,
                state_machine_handler,
                state_machine_commands,
                purge_executor: Arc::new(purge_executor),
            },
            membership,
            SignalParams::new(
                internal_event_tx,
                internal_event_rx,
                event_tx,
                event_rx,
                cmd_tx,
                cmd_rx,
                self.shutdown_signal,
            ),
            arc_node_config.clone(),
        )
    }

    /// Build a Node instance (without RPC server)
    ///
    /// Wraps the Raft instance in a Node container for integration testing.
    pub fn build_node(mut self) -> Node<MockTypeConfig> {
        let shutdown_signal = self.shutdown_signal.clone();
        let sm_worker = self.take_or_idle_sm_worker();
        let raft = self.build_raft();
        let event_tx = raft.event_sender();
        let cmd_tx = raft.cmd_sender();
        let node_config = raft.ctx.node_config.clone();
        let membership = raft.ctx.membership.clone();
        let transport = raft.ctx.transport().clone();
        let read_lease = raft.read_lease();
        let (rpc_ready_tx, _rpc_ready_rx) = watch::channel(false);
        let leader_notifier = LeaderNotifier::new();
        let (_membership_tx, membership_rx) = watch::channel(MembershipSnapshot::default());
        let data_dir = crate::node::DataDir::for_test();
        let data_dir_lock =
            DataDirLock::acquire(data_dir.as_path()).expect("acquire test data_dir lock");

        Node::<MockTypeConfig> {
            node_id: raft.node_id,
            raft_core: Arc::new(Mutex::new(raft)),
            membership,
            transport,
            event_tx,
            read_handle: crate::api::ReadHandle::new(None, cmd_tx.clone()),
            cmd_tx,
            ready: AtomicBool::new(false),
            rpc_ready_tx,
            leader_notifier,
            membership_rx,
            node_config,
            #[cfg(feature = "watch")]
            watch_registry: None,
            #[cfg(feature = "watch")]
            _watch_dispatcher_handle: None,
            sm_worker,
            rpc_server_handle: std::sync::Mutex::new(None),
            read_actor_handle: std::sync::Mutex::new(None),
            shutdown_signal,
            read_lease,
            _data_dir: data_dir,
            _data_dir_lock: data_dir_lock,
        }
    }

    /// Build a Node instance with integrated gRPC server
    ///
    /// This variant starts the RPC server in a background task,
    /// useful for end-to-end testing with network communication.
    pub fn build_node_with_rpc_server(mut self) -> Arc<Node<MockTypeConfig>> {
        let shutdown = self.shutdown_signal.clone();
        let node_config = self.node_config.clone().unwrap_or_else(|| {
            let mut config = RaftNodeConfig::new()
                .expect("Should succeed to init RaftNodeConfig")
                .validate()
                .expect("Should succeed to validate RaftNodeConfig");
            // This builder binds the listen address; the default one is the same for every test
            // and collides when tests run in parallel.
            config.cluster.listen_address = crate::test_utils::free_listen_address();
            config
        });
        // Raft and the RPC server must see the same config, including the address bound below.
        self.node_config = Some(node_config.clone());
        let sm_worker = self.take_or_idle_sm_worker();

        let raft = self.build_raft();
        let event_tx = raft.event_sender();
        let cmd_tx = raft.cmd_sender();
        let membership = raft.ctx.membership.clone();
        let transport = raft.ctx.transport().clone();
        let read_lease = raft.read_lease();
        trace!(
            node_config.raft.election.election_timeout_min,
            "build_node_with_rpc_server"
        );
        let node_config_arc = Arc::new(node_config);
        let (rpc_ready_tx, _rpc_ready_rx) = watch::channel(false);
        let leader_notifier = LeaderNotifier::new();
        let (_membership_tx, membership_rx) = watch::channel(MembershipSnapshot::default());
        let data_dir = crate::node::DataDir::for_test();
        let data_dir_lock =
            DataDirLock::acquire(data_dir.as_path()).expect("acquire test data_dir lock");

        let node = Arc::new(Node::<MockTypeConfig> {
            node_id: raft.node_id,
            raft_core: Arc::new(Mutex::new(raft)),
            membership,
            transport,
            event_tx,
            read_handle: crate::api::ReadHandle::new(None, cmd_tx.clone()),
            cmd_tx,
            ready: AtomicBool::new(false),
            rpc_ready_tx,
            leader_notifier,
            membership_rx,
            node_config: node_config_arc.clone(),
            #[cfg(feature = "watch")]
            watch_registry: None,
            #[cfg(feature = "watch")]
            _watch_dispatcher_handle: None,
            sm_worker,
            rpc_server_handle: std::sync::Mutex::new(None),
            read_actor_handle: std::sync::Mutex::new(None),
            shutdown_signal: shutdown.clone(),
            read_lease,
            _data_dir: data_dir,
            _data_dir_lock: data_dir_lock,
        });
        let node_clone = node.clone();
        let listen_address = node_config_arc.cluster.listen_address;
        let incoming = tonic::transport::server::TcpIncoming::bind(listen_address)
            .unwrap_or_else(|e| panic!("failed to bind RPC listen address {listen_address}: {e}"))
            .with_nodelay(Some(node_config_arc.network.tcp_nodelay));
        let node_config = node_config_arc.clone();
        tokio::spawn(async move {
            if let Err(e) =
                grpc::start_rpc_server(node_clone, incoming, (*node_config).clone(), shutdown).await
            {
                eprintln!("RPC server stops. {e:?}");
                error!("RPC server stops. {e:?}");
            }
        });

        node
    }

    /// Set the node ID (defaults to 1)
    pub fn id(
        mut self,
        id: u32,
    ) -> Self {
        self.id = Some(id);
        self
    }

    /// Set a custom initial Raft role
    pub fn with_role(
        mut self,
        role: RaftRole<MockTypeConfig>,
    ) -> Self {
        self.role = Some(role);
        self
    }

    /// Set a custom Raft log implementation
    pub fn with_raft_log(
        mut self,
        raft_log: MockRaftLog,
    ) -> Self {
        self.raft_log = Some(raft_log);
        self
    }

    /// Set a custom state machine implementation
    pub fn with_state_machine(
        mut self,
        sm: MockStateMachine,
    ) -> Self {
        self.state_machine = Some(Arc::new(sm));
        self
    }

    /// Set a custom network transport
    pub fn with_transport(
        mut self,
        transport: MockTransport,
    ) -> Self {
        self.transport = Some(transport);
        self
    }

    /// Set a custom membership handler
    pub fn with_membership(
        mut self,
        membership: MockMembership<MockTypeConfig>,
    ) -> Self {
        self.membership = Some(Arc::new(membership));
        self
    }

    /// Set a custom election handler
    pub fn with_election_handler(
        mut self,
        election_handler: MockElectionCore<MockTypeConfig>,
    ) -> Self {
        self.election_handler = Some(election_handler);
        self
    }

    /// Set a custom replication handler
    pub fn with_replication_handler(
        mut self,
        replication_handler: MockReplicationCore<MockTypeConfig>,
    ) -> Self {
        self.replication_handler = Some(replication_handler);
        self
    }

    /// Set a custom state machine handler
    pub fn with_state_machine_handler(
        mut self,
        state_machine_handler: MockStateMachineHandler<MockTypeConfig>,
    ) -> Self {
        self.state_machine_handler = Some(Arc::new(state_machine_handler));
        self
    }

    /// Set the state machine worker the built `Node` starts and stops in `run()`, together with
    /// its queue (the second value of `sm_worker_with_writer`), which the Raft loop delivers
    /// committed entries to.
    pub fn with_sm_worker(
        mut self,
        sm_worker: SmWorkerHandle<MockTypeConfig>,
        queue: mpsc::UnboundedSender<StateMachineCommand>,
    ) -> Self {
        self.sm_worker = Some(sm_worker);
        self.sm_queue = Some(queue);
        self
    }

    /// The worker the node runs: the one supplied, or an idle one whose queue is wired into the
    /// Raft loop the same way.
    fn take_or_idle_sm_worker(&mut self) -> SmWorkerHandle<MockTypeConfig> {
        if let Some(sm_worker) = self.sm_worker.take() {
            return sm_worker;
        }
        let (sm_worker, queue) = idle_sm_worker();
        self.sm_queue = Some(queue);
        sm_worker
    }

    /// Set custom node configuration
    pub fn with_node_config(
        mut self,
        node_config: RaftNodeConfig,
    ) -> Self {
        self.node_config = Some(node_config);
        self
    }

    /// Set the database root directory path
    ///
    /// Automatically updates the node configuration with the provided path.
    /// `data_dir` is unused — data_dir isn't a `d-engine-core` concept
    /// anymore (see #9); kept as a no-op parameter for the one call site.
    pub fn with_db_path(
        self,
        _data_dir: impl AsRef<Path>,
    ) -> Self {
        self
    }

    /// Enable or disable election handling (defaults to enabled)
    ///
    /// Set to `false` to prevent automatic elections during testing.
    pub fn turn_on_election(
        mut self,
        is_on: bool,
    ) -> Self {
        self.turn_on_election = Some(is_on);
        self
    }
}

// ==================== Mock Factory Functions ====================

/// Create a mock Raft log with sensible test defaults
pub(crate) fn mock_raft_log() -> MockRaftLog {
    let mut raft_log = MockRaftLog::new();
    raft_log.expect_last_entry_id().returning(|| 0);
    raft_log.expect_durable_index().returning(|| 0);
    raft_log.expect_last_log_id().returning(|| None);
    raft_log.expect_flush().returning(|| Ok(()));
    raft_log.expect_load_hard_state().returning(|| Ok(None));
    raft_log.expect_save_hard_state().returning(|_| Ok(()));
    raft_log.expect_calculate_majority_matched_index().returning(|_, _, _| None);
    raft_log.expect_close().returning(|| ());
    raft_log
}

/// Create a mock network transport
/// A transport whose startup probes succeed: the node startup path asks it whether the
/// cluster is ready and to pre-connect peers.
pub(crate) fn mock_transport() -> MockTransport {
    let mut transport = MockTransport::new();
    transport.expect_check_cluster_is_ready().returning(|_| Ok(()));
    transport.expect_pre_warm_connections().returning(|_| Ok(()));
    transport
}

/// Create a mock election handler
pub(crate) fn mock_election_core() -> MockElectionCore<MockTypeConfig> {
    let mut election_handler = MockElectionCore::new();
    // A candidate runs PreVote before the real election; tests using this default are not about it.
    election_handler
        .expect_broadcast_pre_vote_requests()
        .returning(|_, _, _, _, _| Ok(()));
    election_handler
        .expect_broadcast_vote_requests()
        .returning(|_, _, _, _, _| Ok(()));
    election_handler
}

/// Create a mock replication handler
pub(crate) fn mock_replication_handler() -> MockReplicationCore<MockTypeConfig> {
    MockReplicationCore::new()
}

/// Create a mock state machine with all methods stubbed
pub(crate) fn mock_state_machine() -> MockStateMachine {
    let mut mock = MockStateMachine::new();

    mock.expect_close().returning(|| Ok(()));

    mock.expect_get().returning(|_| Ok(None));
    mock.expect_apply_chunk().returning(|_| Ok(vec![]));

    mock.expect_last_applied().return_const(LogId::default());

    mock.expect_apply_snapshot_from_file().returning(|_, _| Ok(()));
    mock.expect_generate_snapshot_data().returning(|_| Ok(LogId::default()));

    mock
}

/// Create a mock state machine handler
pub(crate) fn mock_state_machine_handler() -> MockStateMachineHandler<MockTypeConfig> {
    let mut state_machine_handler = MockStateMachineHandler::new();
    state_machine_handler.expect_update_pending().returning(|_| {});
    // Commit delivery (also run on shutdown) reads the applied position every iteration.
    state_machine_handler.expect_last_applied().returning(|| 0);
    state_machine_handler.expect_read_from_state_machine().returning(|_| Ok(vec![]));
    state_machine_handler.expect_should_snapshot().returning(|_| false);
    state_machine_handler
}

/// Default `StateMachineCommandSender` for tests that don't care about it. The raft loop hands
/// committed entries to it, so the receiver must stay open or delivery fails with
/// `WorkerUnavailable` and the loop exits. Nothing drains it: a spawned drain task would break
/// every non-`#[tokio::test]` caller of `MockBuilder::build_context()`/`build_raft()` with
/// "there is no reactor running", so the receiver is leaked instead (test-only, tiny).
pub(crate) fn default_state_machine_commands() -> d_engine_core::StateMachineCommandSender {
    let (tx, rx) = mpsc::unbounded_channel();
    std::mem::forget(rx);
    d_engine_core::StateMachineCommandSender::new(tx)
}

/// A real state machine worker around `writer`, not started yet. The second value is a sender of
/// its queue, for tests to feed it the way the Raft loop would.
pub(crate) fn sm_worker_with_writer(
    mut writer: MockStateMachineWriterOps<MockTypeConfig>
) -> (
    SmWorkerHandle<MockTypeConfig>,
    mpsc::UnboundedSender<StateMachineCommand>,
) {
    // The worker (or the handle, if never started) closes the state machine. Added last, so a
    // test's own `expect_close` keeps precedence.
    writer.expect_close().returning(|| Ok(()));
    let (tx, rx) = mpsc::unbounded_channel();
    let (events_tx, events_rx) = mpsc::unbounded_channel();
    // Apply results must have somewhere to go; leaked like `default_state_machine_commands`.
    std::mem::forget(events_rx);
    let worker = StateMachineWorker::new(1, Arc::new(writer), tx.clone(), rx, events_tx);
    (SmWorkerHandle::new(worker, tx.clone()), tx)
}

/// The worker mock nodes get unless a test supplies one: its writer expects no apply at all.
pub(crate) fn idle_sm_worker() -> (
    SmWorkerHandle<MockTypeConfig>,
    mpsc::UnboundedSender<StateMachineCommand>,
) {
    sm_worker_with_writer(MockStateMachineWriterOps::new())
}

/// Create a mock purge executor
pub(crate) fn mock_purge_exewcutor() -> MockPurgeExecutor {
    let mut purge_exewcutor = MockPurgeExecutor::new();
    purge_exewcutor.expect_execute_purge().returning(|_| Ok(()));
    purge_exewcutor
}

/// Create a mock membership handler
pub(crate) fn mock_membership() -> MockMembership<MockTypeConfig> {
    let mut membership = MockMembership::new();
    membership.expect_can_rejoin().returning(|_, _| Ok(()));
    membership.expect_voters().returning(Vec::new);
    membership.expect_replication_peers().returning(Vec::new);
    membership.expect_members().returning(Vec::new);

    membership
        .expect_retrieve_cluster_membership_config()
        .returning(|_current_leader_id| ClusterMembership {
            version: 1,
            nodes: vec![],
            current_leader_id: None,
        });
    membership.expect_get_peers_id_with_condition().returning(|_| vec![]);
    // Every node in a test is an active voter: only an active voter may start an election.
    membership.expect_retrieve_node_meta().returning(|id| {
        Some(d_engine_proto::server::cluster::NodeMeta {
            id,
            address: format!("http://127.0.0.1:{}", 55000 + id),
            role: d_engine_proto::common::NodeRole::Follower.into(),
            status: d_engine_proto::common::NodeStatus::Active.into(),
        })
    });
    // Same address `retrieve_node_meta` reports, for callers that only need the address.
    membership
        .expect_get_address()
        .returning(|id| Some(format!("http://127.0.0.1:{}", 55000 + id)));
    membership
}

/// Create a RaftContext with mock components
pub(crate) fn mock_raft_context_internal(
    id: u32,
    storage: RaftStorageHandles<MockTypeConfig>,
    transport: Arc<MockTransport>,
    membership: Arc<MockMembership<MockTypeConfig>>,
    handlers: RaftCoreHandlers<MockTypeConfig>,
    node_config: RaftNodeConfig,
) -> RaftContext<MockTypeConfig> {
    RaftContext {
        node_id: id,
        storage,

        transport,
        membership,

        handlers,

        node_config: Arc::new(node_config),
    }
}
