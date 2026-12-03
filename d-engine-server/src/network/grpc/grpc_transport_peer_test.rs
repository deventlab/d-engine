//! What the gRPC transport owns about each peer: its cached connections, its health count
//! and the startup probes. These lived in membership before #484.

use std::time::Duration;

use d_engine_core::RaftNodeConfig;
use d_engine_core::Transport;
use d_engine_proto::common::NodeRole::Follower;
use d_engine_proto::common::NodeStatus;
use d_engine_proto::server::cluster::NodeMeta;
use tokio::sync::oneshot;
use tracing_test::traced_test;

use crate::network::ConnectionType;
use crate::network::grpc::grpc_transport::GrpcTransport;
use crate::test_utils::MockNode;
use crate::test_utils::MockRpcService;
use crate::utils::net::address_str;

fn transport(config: RaftNodeConfig) -> GrpcTransport {
    GrpcTransport::new(1, config)
}

fn voter(
    id: u32,
    address: String,
) -> NodeMeta {
    NodeMeta {
        id,
        address,
        role: Follower as i32,
        status: NodeStatus::Active.into(),
    }
}

/// A port nothing listens on: binding and dropping the listener frees it, so connecting fails
/// at once, without depending on the host's DNS resolver.
fn closed_port() -> u16 {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().port()
}

/// A peer that serves gRPC until the returned sender is dropped.
async fn live_peer() -> (String, oneshot::Sender<()>) {
    let (tx, rx) = oneshot::channel::<()>();
    let (port, _addr) = MockNode::mock_listener(MockRpcService::default(), rx, true).await.unwrap();
    (format!("127.0.0.1:{port}"), tx)
}

fn has_cached(
    transport: &GrpcTransport,
    peer_id: u32,
) -> bool {
    transport.connection_cache.cache.iter().any(|e| e.key().0 == peer_id)
}

mod peer_health {
    use super::*;

    /// Failing to connect counts toward the unreachable-peer warning, which is logged once
    /// the count reaches the threshold. A connection that does open does not clear the
    /// count: only an RPC result says the peer is healthy.
    #[tokio::test]
    #[traced_test]
    async fn test_connect_failures_reach_the_warning_threshold_and_connecting_does_not_reset() {
        let mut config = RaftNodeConfig::default();
        config.raft.membership.zombie.threshold = 2;
        config.raft.membership.zombie.startup_grace = Duration::ZERO;
        let transport = transport(config);
        let dead = address_str(&format!("127.0.0.1:{}", closed_port()));

        let channel = transport.get_peer_channel(100, ConnectionType::Control, &dead).await;
        assert!(channel.is_none());
        assert_eq!(
            transport.health_monitor.failure_counts.get(&100).map(|c| *c),
            Some(1)
        );

        transport.get_peer_channel(100, ConnectionType::Control, &dead).await;
        assert!(
            logs_contain("Peer unreachable after repeated connection failures"),
            "the second failure reaches the threshold and reports node 100"
        );

        let (live, _stop) = live_peer().await;
        transport
            .get_peer_channel(100, ConnectionType::Control, &address_str(&live))
            .await;
        assert!(
            transport.health_monitor.failure_counts.get(&100).is_some(),
            "opening a connection must not reset the failure count"
        );
    }
}

mod pre_warm {
    use super::*;

    /// Pre-warming opens every connection type to every reachable peer.
    #[tokio::test]
    #[traced_test]
    async fn test_pre_warm_opens_every_connection_type_to_every_peer() {
        let transport = transport(RaftNodeConfig::default());
        let (a, _stop_a) = live_peer().await;
        let (b, _stop_b) = live_peer().await;

        transport.pre_warm_connections(vec![voter(2, a), voter(3, b)]).await.unwrap();

        for peer_id in [2, 3] {
            for conn_type in ConnectionType::all() {
                assert!(
                    transport.connection_cache.cache.contains_key(&(peer_id, conn_type)),
                    "missing {conn_type:?} connection to node {peer_id}"
                );
            }
        }
        assert!(logs_contain("Pre-warmed Control connection to node 2"));
        assert!(!logs_contain("Failed to pre-warm"));
    }

    /// Later RPCs look peers up by the address membership reports, in `http://host:port` form.
    /// Pre-warming must cache under that same form, or every RPC would miss the cache and
    /// open a new connection.
    #[tokio::test]
    async fn test_pre_warmed_connection_is_reused_by_later_rpcs() {
        let transport = transport(RaftNodeConfig::default());
        let (raw, _stop) = live_peer().await;

        transport.pre_warm_connections(vec![voter(2, raw.clone())]).await.unwrap();
        let cached = transport
            .connection_cache
            .cache
            .get(&(2, ConnectionType::Control))
            .map(|e| e.address.clone());

        assert_eq!(cached, Some(address_str(&raw)));
    }

    /// An unreachable peer is skipped: pre-warming still succeeds and still connects the
    /// others.
    #[tokio::test]
    #[traced_test]
    async fn test_pre_warm_skips_unreachable_peer() {
        let transport = transport(RaftNodeConfig::default());
        let (a, _stop_a) = live_peer().await;
        let (b, _stop_b) = live_peer().await;
        let dead = format!("127.0.0.1:{}", closed_port());

        transport
            .pre_warm_connections(vec![voter(2, a), voter(3, dead), voter(4, b)])
            .await
            .expect("an unreachable peer must not fail pre-warming");

        assert!(has_cached(&transport, 2));
        assert!(has_cached(&transport, 4));
        assert!(!has_cached(&transport, 3));
        assert!(logs_contain(
            "Failed to pre-warm Control connection to node 3"
        ));
        assert!(logs_contain(
            "Connection pre-warming failed for one or more peers"
        ));
    }

    #[tokio::test]
    #[traced_test]
    async fn test_pre_warm_without_peers_succeeds() {
        let transport = transport(RaftNodeConfig::default());

        transport.pre_warm_connections(vec![]).await.unwrap();

        assert!(logs_contain("No replication peers found"));
    }
}

/// Moved from the membership tests: probing peers at startup is the transport's job.
mod cluster_ready {
    use std::time::Duration;
    use std::time::Instant;

    use super::*;

    /// Case 1: Test all peers are healthy
    #[tokio::test]
    async fn test_check_cluster_is_ready_case1() {
        let peer_ids = vec![2, 3];
        let mut mock_services = Vec::new();

        let mut config = RaftNodeConfig::default();
        config.retry.membership.max_retries = 3;
        config.raft.membership.cluster_healthcheck_probe_service_name =
            "d_engine.server.cluster.ClusterManagementService".to_string();

        // Two voters
        let mut voters: Vec<NodeMeta> = peer_ids
            .iter()
            .map(|id| NodeMeta {
                id: *id,
                address: "127.0.0.1:0".to_string(),
                role: Follower as i32,
                status: NodeStatus::Active.into(),
            })
            .collect();
        let transport = transport(config);

        // Create mock services for peers
        for &id in &peer_ids {
            let (tx, rx) = oneshot::channel::<()>();
            let service = MockRpcService::default();
            let (port, addr) = MockNode::mock_listener(service, rx, true).await.unwrap();
            set_address(&mut voters, id, format!("127.0.0.1:{port}"));
            println!("{:?}---", &addr);
            mock_services.push((tx, addr));
        }

        tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;

        // Verify cluster health
        let result = transport.check_cluster_is_ready(voters.clone()).await;
        assert!(result.is_ok(), "Should return OK for healthy cluster");

        // Cleanup
        for (tx, _) in mock_services {
            let _ = tx.send(());
        }
    }

    /// Case 2: Test failed connection to peers
    #[tokio::test]
    async fn test_check_cluster_is_ready_case2() {
        // One unreachable voter
        let mut config = RaftNodeConfig::default();
        config.retry.membership.max_retries = 1;

        let voters: Vec<NodeMeta> = vec![NodeMeta {
            id: 2,
            address: "127.0.0.1:9999".to_string(), // Invalid port
            role: Follower as i32,
            status: NodeStatus::Active.into(),
        }];
        let transport = transport(config);

        let result = transport.check_cluster_is_ready(voters.clone()).await;
        assert!(result.is_err(), "Should return error for unreachable peer");
    }

    /// Case 3: Test peer returns unhealthy status
    #[tokio::test]
    async fn test_check_cluster_is_ready_case3() {
        let (tx, rx) = oneshot::channel::<()>();
        let service = MockRpcService::default();
        let (port, _addr) = MockNode::mock_listener(service, rx, false).await.unwrap();

        let mut config = RaftNodeConfig::default();
        config.retry.membership.max_retries = 1;
        let voters: Vec<NodeMeta> = vec![NodeMeta {
            id: 4,
            address: format!("127.0.0.1:{port}",),
            role: Follower as i32,
            status: NodeStatus::Active.into(),
        }];
        let transport = transport(config);

        let result = transport.check_cluster_is_ready(voters.clone()).await;
        println!("Result: {:?}", &result);
        assert!(result.is_err(), "Should return error for unhealthy peer");

        let _ = tx.send(());
    }

    /// Case 4: Test mixed status responses
    #[tokio::test]
    async fn test_check_cluster_is_ready_case4() {
        let mut mock_services = Vec::new();
        let peer_ids = [5, 6];

        // Two voters
        let mut config = RaftNodeConfig::default();
        config.retry.membership.max_retries = 1;
        let mut voters: Vec<NodeMeta> = peer_ids
            .iter()
            .map(|id| NodeMeta {
                id: *id,
                address: "127.0.0.1:0".to_string(),
                role: Follower as i32,
                status: NodeStatus::Active.into(),
            })
            .collect();
        let transport = transport(config);

        // Create mock services with different responses
        for id in peer_ids.iter() {
            let (tx, rx) = oneshot::channel::<()>();
            let service = MockRpcService::default();
            let (port, addr) = MockNode::mock_listener(service, rx, false).await.unwrap();
            set_address(&mut voters, *id, format!("127.0.0.1:{port}"));
            mock_services.push((tx, addr));
        }

        let result = transport.check_cluster_is_ready(voters.clone()).await;
        assert!(result.is_err(), "Should return error for unhealthy peer");

        // Cleanup
        for (tx, _) in mock_services {
            let _ = tx.send(());
        }
    }

    /// Builds a transport for node 1 and its voters, with one peer per entry of `peers_healthy` (ids 2, 3, ...).
    /// A `true` peer answers the health check as serving, a `false` peer answers as not serving.
    /// `silent_peers` more peers follow, which accept the connection and never answer.
    /// The returned senders and listeners keep the peers alive for as long as the caller holds them.
    async fn cluster_with_peers(
        peers_healthy: &[bool],
        silent_peers: usize,
        config: RaftNodeConfig,
    ) -> (
        GrpcTransport,
        Vec<NodeMeta>,
        Vec<oneshot::Sender<()>>,
        Vec<tokio::net::TcpListener>,
    ) {
        let mut silent = Vec::new();
        let mut nodes = Vec::new();
        for i in 0..peers_healthy.len() {
            nodes.push(NodeMeta {
                id: i as u32 + 2,
                address: "127.0.0.1:0".to_string(),
                role: Follower as i32,
                status: NodeStatus::Active.into(),
            });
        }
        for i in 0..silent_peers {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            nodes.push(NodeMeta {
                id: (peers_healthy.len() + i) as u32 + 2,
                address: listener.local_addr().unwrap().to_string(),
                role: Follower as i32,
                status: NodeStatus::Active.into(),
            });
            silent.push(listener);
        }
        let mut voters: Vec<NodeMeta> = nodes;
        let transport = transport(config);
        let mut stops = Vec::new();
        for (i, healthy) in peers_healthy.iter().enumerate() {
            let (tx, rx) = oneshot::channel::<()>();
            let (port, _addr) =
                MockNode::mock_listener(MockRpcService::default(), rx, *healthy).await.unwrap();
            set_address(&mut voters, i as u32 + 2, format!("127.0.0.1:{port}"));
            stops.push(tx);
        }
        (transport, voters, stops, silent)
    }

    fn set_address(
        voters: &mut [NodeMeta],
        id: u32,
        address: String,
    ) {
        voters.iter_mut().find(|v| v.id == id).expect("voter exists").address = address;
    }

    fn quick_failing_config() -> RaftNodeConfig {
        let mut config = RaftNodeConfig::default();
        config.retry.membership.max_retries = 1;
        config
    }

    /// A 3-node cluster whose other two nodes are not serving cannot form a majority.
    #[tokio::test]
    async fn test_check_cluster_is_ready_three_nodes_two_peers_down_fails() {
        let (transport, voters, _stops, _silent) =
            cluster_with_peers(&[false, false], 0, quick_failing_config()).await;

        assert!(transport.check_cluster_is_ready(voters.clone()).await.is_err());
    }

    /// A 3-node cluster starts with one peer down: this node plus the healthy peer are 2 of 3.
    /// Requiring every peer would keep a restarting node from ever joining a cluster that is
    /// already able to elect and commit.
    #[tokio::test]
    async fn test_check_cluster_is_ready_three_nodes_one_peer_down_succeeds() {
        let (transport, voters, _stops, _silent) =
            cluster_with_peers(&[true, false], 0, quick_failing_config()).await;

        assert!(transport.check_cluster_is_ready(voters.clone()).await.is_ok());
    }

    /// A 5-node cluster needs 3: this node plus two healthy peers, so two peers down is enough.
    #[tokio::test]
    async fn test_check_cluster_is_ready_five_nodes_two_peers_down_succeeds() {
        let (transport, voters, _stops, _silent) =
            cluster_with_peers(&[true, true, false, false], 0, quick_failing_config()).await;

        assert!(transport.check_cluster_is_ready(voters.clone()).await.is_ok());
    }

    /// A 5-node cluster with three peers down has this node plus one peer: 2 of 5, no majority.
    #[tokio::test]
    async fn test_check_cluster_is_ready_five_nodes_three_peers_down_fails() {
        let (transport, voters, _stops, _silent) =
            cluster_with_peers(&[true, false, false, false], 0, quick_failing_config()).await;

        assert!(transport.check_cluster_is_ready(voters.clone()).await.is_err());
    }

    /// A single-node cluster has no peer to wait for: this node alone is the majority.
    #[tokio::test]
    async fn test_check_cluster_is_ready_single_node_succeeds_without_peers() {
        let (transport, voters, _stops, _silent) =
            cluster_with_peers(&[], 0, quick_failing_config()).await;

        assert!(transport.check_cluster_is_ready(voters.clone()).await.is_ok());
    }

    /// Once a majority is healthy the check returns, without waiting for a peer that never
    /// answers. The slow peer accepts the connection and then stays silent, and its own timeout is
    /// 5s, so waiting for it would take at least that long.
    #[tokio::test]
    async fn test_check_cluster_is_ready_returns_once_majority_is_healthy() {
        let mut config = quick_failing_config();
        config.retry.membership.timeout_ms = 5_000;
        let (transport, voters, _stops, _silent) = cluster_with_peers(&[true], 1, config).await;

        let start = Instant::now();
        let result = transport.check_cluster_is_ready(voters.clone()).await;

        assert!(result.is_ok());
        assert!(
            start.elapsed() < Duration::from_secs(2),
            "returned after {:?}: it waited for the silent peer",
            start.elapsed()
        );
    }

    /// When no majority can be reached the check gives up at `startup_quorum_timeout`, not at the
    /// peers' own much longer timeouts.
    #[tokio::test]
    async fn test_check_cluster_is_ready_without_majority_fails_at_startup_quorum_timeout() {
        let mut config = quick_failing_config();
        config.retry.membership.timeout_ms = 5_000;
        config.raft.membership.startup_quorum_timeout = Duration::from_millis(300);
        let (transport, voters, _stops, _silent) = cluster_with_peers(&[], 2, config).await;

        let start = Instant::now();
        let result = transport.check_cluster_is_ready(voters.clone()).await;

        assert!(result.is_err());
        assert!(
            start.elapsed() < Duration::from_secs(2),
            "took {:?}",
            start.elapsed()
        );
    }

    /// Shutdown during startup drops the readiness check before it finishes, and the check cannot
    /// abort the peer checks it started: dropping a Tokio task handle only detaches the task. A
    /// detached check goes on retrying for the whole retry budget, which can be hours.
    ///
    /// Both peers accept the connection and never answer. Once the check is cancelled the peer
    /// connections must be closed, which only happens when the tasks holding them are gone.
    #[tokio::test]
    async fn test_check_cluster_is_ready_stops_peer_checks_when_it_is_cancelled() {
        use tokio::io::AsyncReadExt;

        let mut config = quick_failing_config();
        // A peer check that is left running holds its connection this long: the peer accepts the
        // connection and never answers the health request.
        config.retry.membership.timeout_ms = 30_000;
        config.network.control.connect_timeout_in_ms = 30_000;
        config.network.control.request_timeout_in_ms = 30_000;
        let (transport, voters, _stops, silent) = cluster_with_peers(&[], 2, config).await;

        let cancelled = tokio::time::timeout(
            Duration::from_millis(300),
            transport.check_cluster_is_ready(voters.clone()),
        )
        .await;
        assert!(
            cancelled.is_err(),
            "the check must still be waiting when it is cancelled"
        );

        for listener in &silent {
            let (mut connection, _) =
                tokio::time::timeout(Duration::from_secs(2), listener.accept())
                    .await
                    .expect("each peer check must have connected before it was cancelled")
                    .unwrap();
            let closed = tokio::time::timeout(Duration::from_secs(2), async {
                let mut buffer = [0u8; 1024];
                loop {
                    match connection.read(&mut buffer).await {
                        Ok(0) | Err(_) => break,
                        Ok(_) => {}
                    }
                }
            })
            .await;
            assert!(
                closed.is_ok(),
                "a peer check kept its connection open after the readiness check was cancelled"
            );
        }
    }

    /// #428: `run_as_voter` wraps `check_cluster_is_ready()` in
    /// `tokio::time::timeout(startup_quorum_timeout, ...)` so a genuinely
    /// unreachable cluster fails fast at startup instead of waiting out
    /// `retry.membership`'s full budget (~2h worst case at defaults).
    ///
    /// This exercises that exact composition directly against a real
    /// transport and an unreachable peer, configured so its own retry
    /// budget (5 retries x ~100ms) would take far longer than the 30ms outer
    /// timeout — proving the outer timeout, not the internal retry policy,
    /// bounds the wait.
    #[tokio::test]
    async fn test_check_cluster_is_ready_bounded_by_external_timeout() {
        let mut config = RaftNodeConfig::default();
        config.retry.membership.max_retries = 5;
        config.retry.membership.timeout_ms = 50;
        config.retry.membership.base_delay_ms = 50;
        config.retry.membership.max_delay_ms = 50;

        let voters: Vec<NodeMeta> = vec![NodeMeta {
            id: 2,
            address: "127.0.0.1:9999".to_string(), // unreachable
            role: Follower as i32,
            status: NodeStatus::Active.into(),
        }];
        let transport = transport(config);

        let start = Instant::now();
        let result = tokio::time::timeout(
            Duration::from_millis(30),
            transport.check_cluster_is_ready(voters.clone()),
        )
        .await;
        let elapsed = start.elapsed();

        assert!(
            result.is_err(),
            "outer timeout must fire before check_cluster_is_ready's own retry budget exhausts"
        );
        assert!(
            elapsed < Duration::from_millis(500),
            "must not wait anywhere near the internal retry budget (~500ms); took {elapsed:?}"
        );
    }

    /// #428: `check_cluster_is_ready()` must return at `startup_quorum_timeout`
    /// (30ms here), not wait out the ~2s retry budget, and must not hang/panic
    /// while aborting the still-pending per-peer tasks.
    #[tokio::test]
    async fn test_check_cluster_is_ready_aborts_pending_tasks_on_internal_timeout() {
        let mut config = RaftNodeConfig::default();
        config.raft.membership.startup_quorum_timeout = Duration::from_millis(30);
        config.retry.membership.max_retries = 20;
        config.retry.membership.timeout_ms = 100;
        config.retry.membership.base_delay_ms = 100;
        config.retry.membership.max_delay_ms = 100;

        let voters: Vec<NodeMeta> = vec![NodeMeta {
            id: 2,
            address: "127.0.0.1:9999".to_string(), // unreachable
            role: Follower as i32,
            status: NodeStatus::Active.into(),
        }];
        let transport = transport(config);

        let start = Instant::now();
        let result = transport.check_cluster_is_ready(voters.clone()).await;
        let elapsed = start.elapsed();

        assert!(
            result.is_err(),
            "must return an error once startup_quorum_timeout elapses"
        );
        assert!(
            elapsed < Duration::from_millis(500),
            "must return close to startup_quorum_timeout (30ms), not the ~2s unbounded retry budget; took {elapsed:?}"
        );
    }
}

mod forget_peer {
    use super::*;

    /// Forgetting a peer that left the cluster drops every cached connection to it and
    /// keeps the connections to the other peers.
    #[tokio::test]
    #[traced_test]
    async fn test_forget_peer_drops_only_that_peers_connections() {
        let transport = transport(RaftNodeConfig::default());
        let (a, _stop_a) = live_peer().await;
        let (b, _stop_b) = live_peer().await;
        transport.pre_warm_connections(vec![voter(2, a), voter(3, b)]).await.unwrap();
        assert!(has_cached(&transport, 2));

        transport.forget_peer(2);

        assert!(
            !has_cached(&transport, 2),
            "connections to node 2 must be dropped"
        );
        assert!(
            has_cached(&transport, 3),
            "connections to node 3 must be kept"
        );
    }

    /// Node 4 failed once and was then removed from the cluster. A new machine later joins
    /// under the reused id 4 and its first connection fails, as is normal while it starts.
    /// That single failure must not reach a threshold of 2 by adding to the old machine's
    /// count: forgetting the peer clears its failure count. Node 5's count is kept.
    #[tokio::test]
    #[traced_test]
    async fn test_forget_peer_clears_its_failure_count_so_a_reused_id_starts_fresh() {
        let mut config = RaftNodeConfig::default();
        config.raft.membership.zombie.threshold = 2;
        config.raft.membership.zombie.startup_grace = Duration::ZERO;
        let transport = transport(config);
        let dead = address_str(&format!("127.0.0.1:{}", closed_port()));

        transport.get_peer_channel(4, ConnectionType::Control, &dead).await;
        transport.get_peer_channel(5, ConnectionType::Control, &dead).await;

        transport.forget_peer(4);

        assert!(
            transport.health_monitor.failure_counts.get(&4).is_none(),
            "node 4's failure count must be dropped with it"
        );
        assert_eq!(
            transport.health_monitor.failure_counts.get(&5).map(|c| *c),
            Some(1),
            "node 5's failure count must be kept"
        );

        transport.get_peer_channel(4, ConnectionType::Control, &dead).await;

        assert_eq!(
            transport.health_monitor.failure_counts.get(&4).map(|c| *c),
            Some(1),
            "the reused id counts from zero"
        );
        assert!(
            !logs_contain("Peer unreachable after repeated connection failures"),
            "one failure of the new node 4 must not report it unreachable"
        );
    }

    /// Forgetting a peer the transport never talked to is a no-op.
    #[tokio::test]
    async fn test_forget_peer_for_an_unknown_peer_is_a_no_op() {
        let transport = transport(RaftNodeConfig::default());

        transport.forget_peer(42);

        assert!(transport.connection_cache.cache.is_empty());
    }
}

/// Every RPC to a peer, whatever it carries, says whether the peer is reachable. One finished
/// call (after its retries) is recorded once: an unreachable outcome counts as a failure, and
/// any answer, including a denied vote or a refusal, clears the count.
mod rpc_outcomes {
    use d_engine_core::BackoffPolicy;
    use d_engine_core::RetryPolicies;
    use d_engine_core::SnapshotConfig;
    use d_engine_proto::server::cluster::JoinRequest;
    use d_engine_proto::server::cluster::JoinResponse;
    use d_engine_proto::server::cluster::LeaderDiscoveryRequest;
    use d_engine_proto::server::cluster::LeaderDiscoveryResponse;
    use d_engine_proto::server::election::VoteRequest;
    use d_engine_proto::server::election::VoteResponse;
    use d_engine_proto::server::storage::SnapshotChunk;
    use d_engine_proto::server::storage::SnapshotResponse;
    use tonic::Status;

    use crate::test_utils::create_test_chunk;

    use super::*;

    const PEER: u32 = 2;

    fn fast_policy() -> BackoffPolicy {
        BackoffPolicy {
            max_retries: 3,
            timeout_ms: 500,
            base_delay_ms: 1,
            max_delay_ms: 5,
        }
    }

    fn fast_retries() -> RetryPolicies {
        RetryPolicies {
            election: fast_policy(),
            ..Default::default()
        }
    }

    /// A transport whose warning threshold is out of reach, so counts are never reset by a
    /// warning and can be read directly.
    fn counting_transport() -> GrpcTransport {
        let mut config = RaftNodeConfig::default();
        config.raft.membership.zombie.threshold = 1000;
        config.raft.membership.zombie.startup_grace = Duration::ZERO;
        transport(config)
    }

    async fn peer_answering(service: MockRpcService) -> (String, oneshot::Sender<()>) {
        let (tx, rx) = oneshot::channel::<()>();
        let (port, _addr) = MockNode::mock_listener(service, rx, true).await.unwrap();
        (format!("127.0.0.1:{port}"), tx)
    }

    fn failures(transport: &GrpcTransport) -> Option<u32> {
        transport.health_monitor.failure_counts.get(&PEER).map(|c| *c)
    }

    fn vote_request() -> VoteRequest {
        VoteRequest {
            term: 1,
            candidate_id: 1,
            last_log_index: 0,
            last_log_term: 0,
        }
    }

    fn join_request() -> JoinRequest {
        JoinRequest {
            node_id: 1,
            node_role: 0,
            address: "127.0.0.1:1".to_string(),
            status: 0,
        }
    }

    fn discovery_request() -> LeaderDiscoveryRequest {
        LeaderDiscoveryRequest {
            node_id: 1,
            requester_address: "127.0.0.1:1".to_string(),
        }
    }

    /// Node 2's connection is open but its service answers `Unavailable` to every vote
    /// request. The call is retried three times, yet it is one call: one failure is recorded.
    #[tokio::test]
    async fn test_unreachable_election_rpc_counts_one_failure_per_call() {
        let transport = counting_transport();
        let (addr, _stop) = peer_answering(MockRpcService {
            expected_vote_response: Some(Err(Status::unavailable("down"))),
            ..Default::default()
        })
        .await;

        let result =
            transport.send_vote_request(PEER, &addr, vote_request(), &fast_retries()).await;

        assert!(result.is_err());
        assert_eq!(failures(&transport), Some(1));
    }

    /// Node 2 had failed twice, then answers a vote request with a denial. A denied vote is a
    /// round trip that worked: node 2 is reachable and its count is cleared.
    #[tokio::test]
    async fn test_denied_vote_clears_the_failure_count() {
        let transport = counting_transport();
        let (addr, _stop) = peer_answering(MockRpcService {
            expected_vote_response: Some(Ok(VoteResponse {
                term: 1,
                vote_granted: false,
                last_log_index: 0,
                last_log_term: 0,
            })),
            ..Default::default()
        })
        .await;
        transport.health_monitor.failure_counts.insert(PEER, 2);

        let result =
            transport.send_vote_request(PEER, &addr, vote_request(), &fast_retries()).await;

        assert!(!result.unwrap().vote_granted);
        assert_eq!(failures(&transport), None);
    }

    /// Node 2 had failed twice, then refuses a vote request with an error status. The refusal
    /// still came from node 2, so it is reachable: the count is cleared and the error returned.
    #[tokio::test]
    async fn test_refused_election_rpc_counts_as_reachable() {
        let transport = counting_transport();
        let (addr, _stop) = peer_answering(MockRpcService {
            expected_vote_response: Some(Err(Status::failed_precondition("refused"))),
            ..Default::default()
        })
        .await;
        transport.health_monitor.failure_counts.insert(PEER, 2);

        let result =
            transport.send_vote_request(PEER, &addr, vote_request(), &fast_retries()).await;

        assert!(result.is_err());
        assert_eq!(failures(&transport), None);
    }

    /// The leader's service answers `Unavailable` to a join: one failure is recorded for it.
    #[tokio::test]
    async fn test_unreachable_join_counts_one_failure() {
        let transport = counting_transport();
        let (addr, _stop) = peer_answering(MockRpcService {
            expected_join_cluster_response: Some(Err(Status::unavailable("down"))),
            ..Default::default()
        })
        .await;

        let result = transport.join_cluster(PEER, &addr, join_request(), fast_policy()).await;

        assert!(result.is_err());
        assert_eq!(failures(&transport), Some(1));
    }

    /// The leader refuses a join because the node already exists. The leader answered, so it
    /// is reachable: an earlier failure count is cleared.
    #[tokio::test]
    async fn test_refused_join_counts_as_reachable() {
        let transport = counting_transport();
        let (addr, _stop) = peer_answering(MockRpcService {
            expected_join_cluster_response: Some(Err(Status::failed_precondition(
                "already exists",
            ))),
            ..Default::default()
        })
        .await;
        transport.health_monitor.failure_counts.insert(PEER, 2);

        let result = transport.join_cluster(PEER, &addr, join_request(), fast_policy()).await;

        assert!(result.is_err());
        assert_eq!(failures(&transport), None);
    }

    /// An accepted join clears an earlier failure count of the leader.
    #[tokio::test]
    async fn test_accepted_join_clears_the_failure_count() {
        let transport = counting_transport();
        let (addr, _stop) = peer_answering(MockRpcService {
            expected_join_cluster_response: Some(Ok(JoinResponse {
                success: true,
                ..Default::default()
            })),
            ..Default::default()
        })
        .await;
        transport.health_monitor.failure_counts.insert(PEER, 2);

        let result = transport.join_cluster(PEER, &addr, join_request(), fast_policy()).await;

        assert!(result.unwrap().success);
        assert_eq!(failures(&transport), None);
    }

    /// Node 2's connection was opened and cached, then node 2 went down. Opening a replication
    /// stream over the cached connection fails as unreachable: the stale connection is dropped,
    /// so the next attempt dials afresh, and one failure is counted.
    #[tokio::test]
    async fn test_stream_to_a_peer_that_went_down_drops_its_connections_and_counts_a_failure() {
        let transport = counting_transport();
        let (addr, stop) = live_peer().await;
        let channel = transport.get_peer_channel(PEER, ConnectionType::Data, &addr).await;
        assert!(channel.is_some(), "connecting to a live peer must succeed");
        drop(stop);
        tokio::time::sleep(Duration::from_millis(50)).await;

        let result = transport.open_replication_stream(PEER, &addr, false, 8).await;

        assert!(result.is_err());
        assert!(
            !has_cached(&transport, PEER),
            "the stale connection to node 2 must be dropped"
        );
        assert_eq!(failures(&transport), Some(1));
    }

    /// Node 2 refuses the replication stream (its service does not implement it). The refusal
    /// came over a working connection: the connection is kept and node 2 counts as reachable.
    #[tokio::test]
    async fn test_refused_stream_keeps_the_connection_and_counts_as_reachable() {
        let transport = counting_transport();
        let (addr, _stop) = live_peer().await;
        transport.health_monitor.failure_counts.insert(PEER, 2);

        let result = transport.open_replication_stream(PEER, &addr, false, 8).await;

        assert!(result.is_err());
        assert!(
            has_cached(&transport, PEER),
            "the working connection to node 2 must be kept"
        );
        assert_eq!(failures(&transport), None);
    }

    fn one_chunk_snapshot()
    -> futures::stream::BoxStream<'static, d_engine_core::Result<SnapshotChunk>> {
        use futures::StreamExt;
        futures::stream::iter(vec![Ok(create_test_chunk(0, &[7; 16], 1, 1, 1))]).boxed()
    }

    /// Node 2 had failed twice, then took a whole snapshot. A finished push proves node 2 is
    /// reachable, so its count is cleared: otherwise one more failure would report a peer that
    /// just received a snapshot as unreachable.
    #[tokio::test]
    async fn test_successful_snapshot_push_clears_the_failure_count() {
        let transport = counting_transport();
        let (addr, _stop) = peer_answering(MockRpcService {
            expected_snapshot_response: Some(Ok(SnapshotResponse {
                term: 1,
                success: true,
                next_chunk: 0,
            })),
            ..Default::default()
        })
        .await;
        transport.health_monitor.failure_counts.insert(PEER, 2);

        let result = transport
            .send_snapshot(PEER, &addr, one_chunk_snapshot(), SnapshotConfig::default())
            .await;

        assert!(result.is_ok(), "setup: the push succeeds, got {result:?}");
        assert_eq!(failures(&transport), None);
    }

    /// A failed push leaves the count as it was. Its error does not say whether node 2 was
    /// unreachable or refused the snapshot (for example, out of disk), so it is not counted
    /// either way.
    #[tokio::test]
    async fn test_failed_snapshot_push_leaves_the_failure_count_unchanged() {
        let transport = counting_transport();
        let (addr, _stop) = peer_answering(MockRpcService {
            expected_snapshot_response: Some(Ok(SnapshotResponse {
                term: 1,
                success: false,
                next_chunk: 0,
            })),
            ..Default::default()
        })
        .await;
        transport.health_monitor.failure_counts.insert(PEER, 2);

        let result = transport
            .send_snapshot(PEER, &addr, one_chunk_snapshot(), SnapshotConfig::default())
            .await;

        assert!(result.is_err(), "setup: node 2 rejects the snapshot");
        assert_eq!(failures(&transport), Some(2));
    }

    /// A voter that answers discovery is reachable; one that answers `Unavailable` is not.
    #[tokio::test]
    async fn test_discovery_records_each_voters_outcome() {
        let transport = counting_transport();
        let (answering, _stop_a) = peer_answering(MockRpcService {
            expected_discover_leader_response: Some(Ok(LeaderDiscoveryResponse {
                leader_id: 5,
                leader_address: "127.0.0.1:5005".to_string(),
                term: 3,
            })),
            ..Default::default()
        })
        .await;
        let (down, _stop_b) = peer_answering(MockRpcService {
            expected_discover_leader_response: Some(Err(Status::unavailable("down"))),
            ..Default::default()
        })
        .await;
        transport.health_monitor.failure_counts.insert(PEER, 2);

        let answers = transport
            .discover_leader(
                discovery_request(),
                vec![voter(PEER, answering), voter(3, down)],
                false,
            )
            .await
            .unwrap();

        assert_eq!(answers.len(), 1);
        assert_eq!(failures(&transport), None, "node 2 answered");
        assert_eq!(
            transport.health_monitor.failure_counts.get(&3).map(|c| *c),
            Some(1),
            "node 3 was unreachable"
        );
    }
}
