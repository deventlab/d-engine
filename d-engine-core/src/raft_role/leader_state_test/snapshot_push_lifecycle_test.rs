//! What must happen to a snapshot push that is still running when something else happens to
//! its peer: the peer is removed, the leader steps down, the replication stream breaks, or
//! the replication worker dies. Also what a peer removed and added back under the same id
//! inherits from before its removal: nothing.
//!
//! The transport used here holds every snapshot push open until the test releases it, so a
//! test can change the cluster while a push is in flight and then watch what the push does.

use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;

use d_engine_proto::common::LogId;
use d_engine_proto::common::NodeRole::Follower;
use d_engine_proto::common::NodeStatus;
use d_engine_proto::server::cluster::NodeMeta;
use d_engine_proto::server::election::VoteRequest;
use d_engine_proto::server::election::VoteResponse;
use d_engine_proto::server::storage::SnapshotChunk;
use d_engine_proto::server::storage::SnapshotMetadata;
use futures::StreamExt;
use futures::stream::BoxStream;
use tokio::sync::Notify;
use tokio::sync::mpsc;
use tokio::sync::oneshot;

use crate::MockMembership;
use crate::MockRaftLog;
use crate::RaftContext;
use crate::RaftCoreHandlers;
use crate::RaftStorageHandles;
use crate::ReplicationStream;
use crate::event::InternalEvent;
use crate::raft_role::leader_state::LeaderState;
use crate::raft_role::leader_state::ReplicationTask;
use crate::raft_role::role_state::PeerReplicationState;
use crate::raft_role::role_state::RaftRoleState;
use crate::raft_role::role_state::SnapshotPushId;
use crate::test_utils::mock::default_state_machine_commands;

const PEER: u32 = 2;
const OTHER_PEER: u32 = 3;
const WAIT: Duration = Duration::from_secs(2);

// ── transport that holds snapshot pushes open ────────────────────────────────

/// What the transport saw of snapshot pushes.
#[derive(Default)]
struct PushLog {
    started: Notify,
    release: Notify,
    finished: AtomicBool,
    /// The push future was dropped before it finished: the push was cancelled.
    cancelled: AtomicBool,
}

/// Marks the push as cancelled if its future is dropped before it finishes.
struct CancelWatch {
    log: Arc<PushLog>,
    done: bool,
}

impl Drop for CancelWatch {
    fn drop(&mut self) {
        if !self.done {
            self.log.cancelled.store(true, Ordering::SeqCst);
        }
    }
}

#[derive(Default)]
struct HeldPushTransport {
    push: Arc<PushLog>,
    /// One sender per opened replication stream: dropping it ends that stream, as when the
    /// connection to the peer breaks.
    stream_breakers: Mutex<VecDeque<oneshot::Sender<()>>>,
    streams_opened: AtomicUsize,
    /// Opening a stream panics once this many streams have been opened, so the worker dies.
    panic_after_streams: Option<usize>,
}

impl HeldPushTransport {
    fn break_oldest_stream(&self) {
        let breaker = self.stream_breakers.lock().unwrap().pop_front();
        drop(breaker.expect("a replication stream is open"));
    }
}

#[async_trait::async_trait]
impl crate::Transport for HeldPushTransport {
    async fn pre_warm_connections(
        &self,
        _peers: Vec<NodeMeta>,
    ) -> crate::Result<()> {
        unimplemented!("not used by these tests")
    }

    async fn check_cluster_is_ready(
        &self,
        _voters: Vec<NodeMeta>,
    ) -> crate::Result<()> {
        unimplemented!("not used by these tests")
    }

    async fn send_vote_request(
        &self,
        _peer_id: u32,
        _peer_address: &str,
        _request: VoteRequest,
        _retry: &crate::RetryPolicies,
    ) -> crate::Result<VoteResponse> {
        unimplemented!("not used by these tests")
    }

    async fn send_pre_vote_request(
        &self,
        _peer_id: u32,
        _peer_address: &str,
        _request: VoteRequest,
        _retry: &crate::RetryPolicies,
    ) -> crate::Result<VoteResponse> {
        unimplemented!("not used by these tests")
    }

    async fn join_cluster(
        &self,
        _leader_id: u32,
        _leader_address: &str,
        _request: d_engine_proto::server::cluster::JoinRequest,
        _retry: crate::BackoffPolicy,
    ) -> crate::Result<d_engine_proto::server::cluster::JoinResponse> {
        unimplemented!("not used by these tests")
    }

    async fn discover_leader(
        &self,
        _request: d_engine_proto::server::cluster::LeaderDiscoveryRequest,
        _voters: Vec<NodeMeta>,
        _rpc_enable_compression: bool,
    ) -> crate::Result<Vec<d_engine_proto::server::cluster::LeaderDiscoveryResponse>> {
        unimplemented!("not used by these tests")
    }

    async fn send_snapshot(
        &self,
        _peer_id: u32,
        _peer_address: &str,
        _chunks: BoxStream<'static, crate::Result<SnapshotChunk>>,
        _config: crate::SnapshotConfig,
    ) -> crate::Result<()> {
        let log = Arc::clone(&self.push);
        let mut watch = CancelWatch {
            log: Arc::clone(&log),
            done: false,
        };
        log.started.notify_one();
        log.release.notified().await;
        watch.done = true;
        log.finished.store(true, Ordering::SeqCst);
        Ok(())
    }

    fn forget_peer(
        &self,
        _peer_id: u32,
    ) {
    }

    async fn open_replication_stream(
        &self,
        _peer_id: u32,
        _peer_address: &str,
        _compress: bool,
        _send_queue_capacity: usize,
    ) -> crate::Result<ReplicationStream> {
        let opened = self.streams_opened.fetch_add(1, Ordering::SeqCst);
        if self.panic_after_streams.is_some_and(|limit| opened >= limit) {
            panic!("replication worker dies while reconnecting");
        }
        let (breaker, broken) = oneshot::channel::<()>();
        self.stream_breakers.lock().unwrap().push_back(breaker);
        // No replies; the stream ends when its breaker is dropped.
        let receiver = futures::stream::once(async move {
            let _ = broken.await;
        })
        .filter_map(|_| async { None })
        .boxed();
        let (sender, _requests) = mpsc::channel(128);
        // Keep the request side open for the life of the stream.
        std::mem::forget(_requests);
        Ok(ReplicationStream { sender, receiver })
    }
}

#[derive(Debug)]
struct HeldPushConfig;

impl crate::TypeConfig for HeldPushConfig {
    type R = MockRaftLog;
    type SE = crate::MockStorageEngine;
    type E = crate::MockElectionCore<Self>;
    type TR = HeldPushTransport;
    type SM = crate::MockStateMachine;
    type M = MockMembership<Self>;
    type REP = crate::MockReplicationCore<Self>;
    type SMH = crate::MockStateMachineHandler<Self>;
    type SMW = crate::MockStateMachineWriterOps<Self>;
    type SNP = crate::MockSnapshotPolicy;
    type PE = crate::MockPurgeExecutor;
}

// ── helpers ──────────────────────────────────────────────────────────────────

fn peer(id: u32) -> NodeMeta {
    NodeMeta {
        id,
        address: format!("http://peer-{id}"),
        status: NodeStatus::Active as i32,
        role: Follower.into(),
    }
}

/// Membership whose peer list the test can change, as a committed config change would.
fn membership(peers: Arc<Mutex<Vec<NodeMeta>>>) -> MockMembership<HeldPushConfig> {
    let mut m = MockMembership::new();
    m.expect_is_single_node_cluster().returning(|| false);
    let voters = Arc::clone(&peers);
    m.expect_voters().returning(move || voters.lock().unwrap().clone());
    let targets = Arc::clone(&peers);
    m.expect_replication_peers().returning(move || targets.lock().unwrap().clone());
    m.expect_get_address().returning(|id| Some(format!("http://peer-{id}")));
    m
}

struct Rig {
    leader: LeaderState<HeldPushConfig>,
    ctx: RaftContext<HeldPushConfig>,
    transport: Arc<HeldPushTransport>,
    peers: Arc<Mutex<Vec<NodeMeta>>>,
    events_tx: mpsc::UnboundedSender<InternalEvent>,
    events_rx: mpsc::UnboundedReceiver<InternalEvent>,
}

async fn rig(transport: HeldPushTransport) -> Rig {
    let transport = Arc::new(transport);
    let peers = Arc::new(Mutex::new(vec![peer(PEER), peer(OTHER_PEER)]));

    let mut raft_log = MockRaftLog::new();
    raft_log.expect_last_entry_id().returning(|| 15);

    let mut state_machine_handler = crate::MockStateMachineHandler::<HeldPushConfig>::new();
    state_machine_handler
        .expect_load_snapshot_data()
        .returning(|_, _| Ok(futures::stream::empty().boxed()));

    let node_config = Arc::new(crate::test_utils::node_config(""));
    let ctx = RaftContext {
        node_id: 1,
        storage: RaftStorageHandles {
            raft_log: Arc::new(raft_log),
            state_machine: Arc::new(crate::MockStateMachine::new()),
        },
        transport: Arc::clone(&transport),
        membership: Arc::new(membership(Arc::clone(&peers))),
        handlers: RaftCoreHandlers {
            election_handler: crate::MockElectionCore::new(),
            replication_handler: crate::MockReplicationCore::new(),
            state_machine_handler: Arc::new(state_machine_handler),
            state_machine_commands: default_state_machine_commands(),
            purge_executor: Arc::new(crate::MockPurgeExecutor::new()),
        },
        node_config: Arc::clone(&node_config),
    };

    let mut leader = LeaderState::<HeldPushConfig>::new(1, node_config);
    leader.init_cluster_metadata(&ctx.membership).await.unwrap();
    let (events_tx, events_rx) = mpsc::unbounded_channel();
    Rig {
        leader,
        ctx,
        transport,
        peers,
        events_tx,
        events_rx,
    }
}

impl Rig {
    /// Starts a snapshot push to `PEER` the way the leader does, and waits until the
    /// transport holds it.
    async fn start_push(&mut self) {
        let metadata = SnapshotMetadata {
            last_included: Some(LogId { term: 1, index: 10 }),
            ..Default::default()
        };
        self.leader.snapshot_push_seq += 1;
        let push = SnapshotPushId {
            term: self.leader.current_term(),
            seq: self.leader.snapshot_push_seq,
        };
        self.leader.send_to_worker_or_spawn(
            PEER,
            ReplicationTask::Snapshot(metadata, push),
            &self.ctx,
            &self.events_tx,
        );
        self.leader
            .set_peer_replication_state(PEER, PeerReplicationState::Snapshot(push));
        tokio::time::timeout(WAIT, self.transport.push.started.notified())
            .await
            .expect("the snapshot push should reach the transport");
    }

    /// Applies a committed config change whose peers are `ids`.
    async fn apply_peers(
        &mut self,
        ids: &[u32],
    ) {
        *self.peers.lock().unwrap() = ids.iter().map(|id| peer(*id)).collect();
        self.leader.handle_membership_applied(&self.ctx, &self.events_tx).await.unwrap();
    }

    /// Feeds every snapshot completion that arrives within `wait` to the leader, as the Raft
    /// loop does. Returns whether each one reported success, in arrival order.
    async fn deliver_snapshot_completions(
        &mut self,
        wait: Duration,
    ) -> Vec<bool> {
        let mut delivered = Vec::new();
        let deadline = tokio::time::Instant::now() + wait;
        while let Ok(Some(event)) = tokio::time::timeout_at(deadline, self.events_rx.recv()).await {
            if let InternalEvent::SnapshotPushCompleted {
                peer_id,
                push_id,
                success,
                last_included_index,
            } = event
            {
                let policy = self.ctx.node_config.retry.install_snapshot;
                self.leader.handle_snapshot_push_completed(
                    peer_id,
                    push_id,
                    success,
                    last_included_index,
                    &policy,
                    1,
                );
                delivered.push(success);
            }
        }
        delivered
    }
}

async fn wait_until(
    what: &str,
    condition: impl Fn() -> bool,
) {
    let deadline = tokio::time::Instant::now() + WAIT;
    while !condition() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting: {what}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

// ── tests ────────────────────────────────────────────────────────────────────

/// A peer removed while a snapshot push to it is still running gets nothing more: the push
/// is cancelled.
///
/// Story: a lagging learner is receiving a large snapshot; the operator removes it before the
/// push ends. If the push kept going, the leader would keep reading and sending the snapshot
/// for minutes to a node that is no longer in the cluster, and the transport would open a new
/// connection to it after the removal had already released that peer's connections.
#[tokio::test]
async fn test_removing_a_peer_cancels_its_running_snapshot_push() {
    let mut rig = rig(HeldPushTransport::default()).await;
    rig.start_push().await;

    rig.apply_peers(&[OTHER_PEER]).await;

    let push = Arc::clone(&rig.transport.push);
    wait_until("the push to the removed peer is cancelled", || {
        push.cancelled.load(Ordering::SeqCst)
    })
    .await;
    assert!(!push.finished.load(Ordering::SeqCst));
}

/// A peer removed during a snapshot push and later added back under the same id is
/// replicated to again: its old push leaves no trace.
///
/// Story: the operator removes a learner that was receiving a snapshot, fixes the machine, and
/// adds it back with the same id. If the leader still remembered "snapshot in flight" for that
/// id, it would send the node neither entries nor a new snapshot, and the node would never
/// catch up.
#[tokio::test]
async fn test_peer_removed_during_a_snapshot_push_and_added_back_is_not_stuck() {
    let mut rig = rig(HeldPushTransport::default()).await;
    rig.start_push().await;

    rig.apply_peers(&[OTHER_PEER]).await;
    // Whatever the removed peer's push still does, the leader handles its outcome.
    rig.transport.push.release.notify_one();
    rig.deliver_snapshot_completions(Duration::from_millis(200)).await;

    rig.apply_peers(&[PEER, OTHER_PEER]).await;

    assert_eq!(
        rig.leader.peer_replication_state(PEER),
        PeerReplicationState::Probe,
        "a peer added back must start fresh, not wait for the snapshot push of its removed self"
    );
}

/// The report of a cancelled push must not settle a newer push to the same peer.
///
/// Story: the leader is pushing a snapshot to node 2 when the operator removes it. The push is
/// cancelled and its "failed" report waits in the leader's event queue. Before the leader gets
/// to it, node 2 is added back under the same id in the same term, and the leader starts a new
/// push. Node 2 is in the Snapshot state again, with a live worker, so the old report looks
/// like it belongs to the new push. If the leader took it, it would move node 2 to Probe while
/// the new push is still sending, could start yet another push that overlaps it, and would
/// start a retry backoff for a failure that never happened to the new push.
///
/// The new push's own report still settles it.
#[tokio::test]
async fn test_cancelled_push_report_does_not_settle_a_newer_push_to_the_same_peer() {
    let mut rig = rig(HeldPushTransport::default()).await;
    rig.start_push().await;

    rig.apply_peers(&[OTHER_PEER]).await;
    let push = Arc::clone(&rig.transport.push);
    wait_until("the first push is cancelled and has reported", || {
        push.cancelled.load(Ordering::SeqCst)
    })
    .await;
    push.cancelled.store(false, Ordering::SeqCst);

    rig.apply_peers(&[PEER, OTHER_PEER]).await;
    rig.start_push().await;

    // Only the first push's report is queued: the new push is still held by the transport.
    let delivered = rig.deliver_snapshot_completions(Duration::from_millis(200)).await;
    assert_eq!(
        delivered,
        vec![false],
        "setup: the cancelled push reported a failure"
    );

    assert!(
        rig.leader.peer_replication_state(PEER).is_snapshot(),
        "the new push is still running, so node 2 must stay in Snapshot"
    );
    let handle = rig.leader.replication_workers.get(&PEER).expect("node 2 has a worker");
    assert_eq!(
        handle.snapshot_failure_count, 0,
        "the new push has not failed"
    );
    assert!(
        handle.snapshot_next_retry_at.is_none(),
        "no retry backoff for a failure the new push never had"
    );
    assert!(
        !push.cancelled.load(Ordering::SeqCst),
        "the new push keeps running"
    );

    push.release.notify_one();
    let delivered = rig.deliver_snapshot_completions(Duration::from_millis(200)).await;
    assert_eq!(
        delivered,
        vec![true],
        "the new push reports its own success"
    );
    assert_eq!(
        rig.leader.peer_replication_state(PEER),
        PeerReplicationState::Probe,
        "the new push's own report moves node 2 out of Snapshot"
    );
}

/// The success report of an earlier push must not settle a newer push to the same peer either.
///
/// Story: a push to node 2 finishes and reports success, but before the leader handles the
/// report the operator removes node 2, adds it back under the same id in the same term, and the
/// leader starts a new push. The old success says nothing about the new push: node 2 must stay
/// in Snapshot until the new push reports.
#[tokio::test]
async fn test_earlier_push_success_does_not_settle_a_newer_push_to_the_same_peer() {
    let mut rig = rig(HeldPushTransport::default()).await;
    rig.start_push().await;
    rig.transport.push.release.notify_one();
    let stale = tokio::time::timeout(WAIT, rig.events_rx.recv())
        .await
        .expect("the first push reports")
        .expect("event channel open");
    let InternalEvent::SnapshotPushCompleted {
        peer_id,
        push_id,
        success,
        last_included_index,
    } = stale
    else {
        panic!("setup: expected the first push's completion, got {stale:?}");
    };
    assert!(success, "setup: the first push succeeded");

    rig.apply_peers(&[OTHER_PEER]).await;
    rig.apply_peers(&[PEER, OTHER_PEER]).await;
    rig.transport.push.finished.store(false, Ordering::SeqCst);
    rig.start_push().await;

    let policy = rig.ctx.node_config.retry.install_snapshot;
    let next_index_before = rig.leader.next_index(PEER);
    rig.leader.handle_snapshot_push_completed(
        peer_id,
        push_id,
        success,
        last_included_index,
        &policy,
        1,
    );

    assert!(
        rig.leader.peer_replication_state(PEER).is_snapshot(),
        "the new push is still running, so node 2 must stay in Snapshot"
    );
    assert_eq!(
        rig.leader.next_index(PEER),
        next_index_before,
        "the earlier push's snapshot must not seed next_index"
    );
    assert!(
        !rig.transport.push.finished.load(Ordering::SeqCst),
        "setup: the new push is still held"
    );
}

/// A peer removed while append requests to it were un-ACKed, and later added back under the
/// same id, can be sent entries again: the old requests do not fill its send window.
///
/// Story: the leader is streaming entries to a follower and has several requests in flight
/// when the operator removes it. No reply will ever release those requests. When the node is
/// added back it starts in Probe, whose window is a single request; if the old requests still
/// counted, the window would already be full and the leader would send the node only
/// heartbeats, never entries.
///
/// Covers both states that can have requests in flight: Replicate (several) and Probe (one,
/// which alone fills the Probe window). The Snapshot state has none; see the test above.
#[tokio::test]
async fn test_peer_removed_with_requests_in_flight_and_added_back_can_be_sent_entries() {
    let cases = [
        (PeerReplicationState::Replicate, vec![5, 10, 15]),
        (PeerReplicationState::Probe, vec![5]),
    ];
    for (state_at_removal, in_flight) in cases {
        let mut rig = rig(HeldPushTransport::default()).await;
        rig.leader.set_peer_replication_state(PEER, state_at_removal);
        for last_index in in_flight {
            rig.leader.record_in_flight(PEER, last_index);
        }
        assert!(
            rig.leader.should_gate_by_inflight(PEER)
                == (state_at_removal == PeerReplicationState::Probe),
            "setup: only the Probe window is full before the removal ({state_at_removal:?})"
        );

        rig.apply_peers(&[OTHER_PEER]).await;
        rig.apply_peers(&[PEER, OTHER_PEER]).await;

        assert_eq!(
            rig.leader.peer_replication_state(PEER),
            PeerReplicationState::Probe,
            "removed in {state_at_removal:?}"
        );
        assert!(
            !rig.leader.should_gate_by_inflight(PEER),
            "removed in {state_at_removal:?}: requests sent before the removal must not fill \
             the window of the peer added back"
        );
    }
}

/// A leader that steps down stops its snapshot pushes.
///
/// Story: the leader loses its term while pushing a snapshot. It is no longer the one who
/// decides what the peer needs; the new leader will push its own snapshot if needed.
/// Stepping down drops the leader state.
#[tokio::test]
async fn test_stepping_down_cancels_a_running_snapshot_push() {
    let mut rig = rig(HeldPushTransport::default()).await;
    rig.start_push().await;

    drop(rig.leader);

    let push = Arc::clone(&rig.transport.push);
    wait_until("the push of the former leader is cancelled", || {
        push.cancelled.load(Ordering::SeqCst)
    })
    .await;
    assert!(!push.finished.load(Ordering::SeqCst));
}

/// A replication stream that breaks during a snapshot push does not stop the push: it runs
/// on its own connection, finishes, and the peer leaves the snapshot state.
///
/// Story: the connection used for log replication drops for a moment while a snapshot is
/// being sent. The worker reconnects; throwing away a push that may be gigabytes in, only
/// because of that blip, would make a slow peer start over again and again.
#[tokio::test]
async fn test_snapshot_push_survives_a_replication_stream_reconnect() {
    let mut rig = rig(HeldPushTransport::default()).await;
    rig.start_push().await;

    rig.transport.break_oldest_stream();
    let transport = Arc::clone(&rig.transport);
    wait_until("the worker reconnects", || {
        transport.streams_opened.load(Ordering::SeqCst) >= 2
    })
    .await;

    let early = rig.deliver_snapshot_completions(Duration::from_millis(100)).await;
    assert!(
        early.is_empty(),
        "a push still running must not report an end: {early:?}"
    );

    rig.transport.push.release.notify_one();
    let delivered = rig.deliver_snapshot_completions(Duration::from_millis(500)).await;

    assert!(!rig.transport.push.cancelled.load(Ordering::SeqCst));
    assert!(rig.transport.push.finished.load(Ordering::SeqCst));
    assert_eq!(delivered, vec![true], "the push reports one successful end");
    assert_eq!(
        rig.leader.peer_replication_state(PEER),
        PeerReplicationState::Probe
    );
}

/// A replication worker that dies during a snapshot push does not leave its peer stuck: the
/// push still reports how it ended, so the peer leaves the snapshot state.
///
/// Story: only a completion report moves a peer out of the snapshot state, and while it is in
/// that state the leader sends it nothing. If a dying worker took its push down with it
/// silently, the peer would wait for a report that never comes.
#[tokio::test]
async fn test_worker_dying_during_a_snapshot_push_does_not_leave_the_peer_stuck() {
    let mut rig = rig(HeldPushTransport {
        panic_after_streams: Some(1),
        ..Default::default()
    })
    .await;
    rig.start_push().await;

    // The worker panics when it tries to reconnect. The push is never released: only the
    // worker's death can end it.
    rig.transport.break_oldest_stream();
    let delivered = rig.deliver_snapshot_completions(Duration::from_millis(500)).await;

    assert!(rig.transport.push.cancelled.load(Ordering::SeqCst));
    assert_eq!(
        delivered,
        vec![false],
        "the cancelled push reports a failure"
    );
    assert_eq!(
        rig.leader.peer_replication_state(PEER),
        PeerReplicationState::Probe
    );
}
