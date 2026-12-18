//! Tests for `EmbeddedEngine::start_with_transport`, the entry point the deterministic simulation
//! uses to run a node on a fake network (#485).
//!
//! | Test | Setup                                      | Expect                                      |
//! |------|--------------------------------------------|---------------------------------------------|
//! | 1    | single node, listen port already taken     | starts and elects itself                    |
//! | 2    | 3 voters, peers reachable only via the mock| pre-vote requests go through the mock       |
//! | 3    | 3 voters, request sent on returned sender  | the node answers with its own membership    |
//! | 4    | single node, read the returned probe       | it shows the node as leader with a commit   |

use std::collections::BTreeSet;
use std::net::TcpListener;
use std::sync::Arc;
use std::time::Duration;

use d_engine_core::InboundEvent;
use d_engine_core::MockTransport;
use d_engine_core::RaftNodeConfig;
use d_engine_proto::common::NodeRole::Follower;
use d_engine_proto::common::NodeStatus;
use d_engine_proto::server::cluster::MetadataRequest;
use d_engine_proto::server::cluster::NodeMeta;
use d_engine_proto::server::election::VoteResponse;
use tokio::sync::mpsc;
use tokio::sync::oneshot;

use crate::api::EmbeddedEngine;
use crate::storage::FileStateMachine;
use crate::storage::FileStorageEngine;
use crate::test_utils::mock_transport;
use crate::test_utils::test_node_config;

/// Any seed: these tests do not depend on election timing.
const SEED: u64 = 42;

async fn storage_and_sm(dir: &tempfile::TempDir) -> (Arc<FileStorageEngine>, FileStateMachine) {
    let storage =
        Arc::new(FileStorageEngine::new(dir.path().join("storage")).expect("create storage"));
    let sm = FileStateMachine::new(dir.path().join("sm"))
        .await
        .expect("create state machine");
    (storage, sm)
}

/// Node 1 in a cluster of voters 1, 2 and 3. Peers 2 and 3 exist only behind the mock transport.
fn three_voter_config() -> RaftNodeConfig {
    let mut config = test_node_config();
    config.cluster.node_id = 1;
    config.cluster.initial_cluster = (1..=3u32)
        .map(|id| NodeMeta {
            id,
            address: format!("127.0.0.1:{}", 1 + id),
            role: Follower as i32,
            status: NodeStatus::Active as i32,
        })
        .collect();
    config
}

/// A transport whose startup probes succeed and whose peers deny every vote. Each pre-vote or
/// vote request reports the peer it was sent to on `sent`.
fn recording_transport(sent: mpsc::UnboundedSender<u32>) -> MockTransport {
    let mut transport = mock_transport();
    let denied = |term| VoteResponse {
        term,
        vote_granted: false,
        last_log_index: 0,
        last_log_term: 0,
    };
    let pre_vote_sent = sent.clone();
    transport
        .expect_send_pre_vote_request()
        .returning(move |peer_id, _, request, _| {
            let _ = pre_vote_sent.send(peer_id);
            Ok(denied(request.term))
        });
    transport.expect_send_vote_request().returning(move |peer_id, _, request, _| {
        let _ = sent.send(peer_id);
        Ok(denied(request.term))
    });
    transport
}

/// Catches: `start_with_transport` going through `NodeBuilder::start()`, which binds the listen
/// address and fails when it is taken. The fake-network path must bind nothing.
#[tokio::test]
async fn test_start_with_transport_listen_port_taken_starts() {
    let dir = tempfile::tempdir().unwrap();
    let (storage, sm) = storage_and_sm(&dir).await;
    let taken = TcpListener::bind("127.0.0.1:0").expect("bind a port");
    let mut config = test_node_config();
    config.cluster.listen_address = taken.local_addr().unwrap();

    let (engine, _inbound, _probe) = EmbeddedEngine::start_with_transport(
        dir.path(),
        storage,
        sm,
        mock_transport(),
        SEED,
        config,
    )
    .await
    .expect("start without binding the listen port");
    let leader = engine.wait_ready(Duration::from_secs(5)).await.expect("single node elects");

    assert_eq!(leader.leader_id, 1);
    engine.stop().await.expect("stop");
}

/// Catches: the node ignoring the given transport (for example falling back to gRPC). Peers 2
/// and 3 are reachable only through the mock, so an election must show up there.
#[tokio::test]
async fn test_start_with_transport_election_uses_given_transport() {
    let dir = tempfile::tempdir().unwrap();
    let (storage, sm) = storage_and_sm(&dir).await;
    let (sent_tx, mut sent_rx) = mpsc::unbounded_channel();

    let (engine, _inbound, _probe) = EmbeddedEngine::start_with_transport(
        dir.path(),
        storage,
        sm,
        recording_transport(sent_tx),
        SEED,
        three_voter_config(),
    )
    .await
    .expect("start");
    let peer = tokio::time::timeout(Duration::from_secs(5), sent_rx.recv())
        .await
        .expect("an election request reaches the transport within 5s")
        .expect("transport still alive");

    assert!(
        peer == 2 || peer == 3,
        "request sent to peer {peer}, expected 2 or 3"
    );
    engine.stop().await.expect("stop");
}

/// Catches: returning a sender that is not this node's inbound channel. A request sent on it must
/// be answered by this node, with this node's membership.
#[tokio::test]
async fn test_start_with_transport_returned_sender_reaches_node() {
    let dir = tempfile::tempdir().unwrap();
    let (storage, sm) = storage_and_sm(&dir).await;
    let (sent_tx, _sent_rx) = mpsc::unbounded_channel();

    let (engine, inbound, _probe) = EmbeddedEngine::start_with_transport(
        dir.path(),
        storage,
        sm,
        recording_transport(sent_tx),
        SEED,
        three_voter_config(),
    )
    .await
    .expect("start");
    let (resp_tx, mut resp_rx) = oneshot::channel();
    inbound
        .send(InboundEvent::ClusterConf(MetadataRequest {}, resp_tx))
        .await
        .expect("node accepts inbound events");
    let membership = tokio::time::timeout(Duration::from_secs(5), &mut resp_rx)
        .await
        .expect("node answers within 5s")
        .expect("response channel open")
        .expect("membership request succeeds");

    let ids: BTreeSet<u32> = membership.nodes.iter().map(|n| n.id).collect();
    assert_eq!(ids, BTreeSet::from([1, 2, 3]));
    engine.stop().await.expect("stop");
}

/// Catches: returning a probe that is not this node's (for example a fresh one). The simulation
/// reads the commit index and role only through it, so a wrong probe makes every check read
/// zeros. A single node elects itself and commits its first entry; the probe must show both.
#[tokio::test]
async fn test_start_with_transport_returned_probe_follows_node() {
    let dir = tempfile::tempdir().unwrap();
    let (storage, sm) = storage_and_sm(&dir).await;

    let (engine, _inbound, probe) = EmbeddedEngine::start_with_transport(
        dir.path(),
        storage,
        sm,
        mock_transport(),
        SEED,
        test_node_config(),
    )
    .await
    .expect("start");
    engine.wait_ready(Duration::from_secs(5)).await.expect("single node elects");
    // The loop publishes at the end of an iteration, which may come after the leader notice.
    let shown = tokio::time::timeout(Duration::from_secs(5), async {
        while !(probe.is_leader() && probe.commit_index() >= 1) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;

    assert!(
        shown.is_ok(),
        "probe after election: is_leader={}, commit_index={}",
        probe.is_leader(),
        probe.commit_index()
    );
    engine.stop().await.expect("stop");
}
