use std::sync::Arc;
use std::time::Duration;

use d_engine_core::Error;
use d_engine_core::MockMembership;
use d_engine_core::MockRaftLog;
use d_engine_core::MockReplicationCore;
use d_engine_core::MockTransport;
use d_engine_core::MockTypeConfig;
use d_engine_core::RaftNodeConfig;
use d_engine_core::RaftRole;
use d_engine_core::learner_state::LearnerState;
use d_engine_proto::common::NodeRole::Follower;
use d_engine_proto::common::NodeRole::Learner;
use d_engine_proto::common::NodeStatus;
use d_engine_proto::server::cluster::JoinResponse;
use d_engine_proto::server::cluster::NodeMeta;
use tokio::sync::watch;
use tracing::debug;
use tracing_test::traced_test;

use crate::test_utils::MockBuilder;
use crate::test_utils::mock_membership;
use crate::test_utils::mock_node;

#[tokio::test]
#[traced_test]
async fn test_readiness_state_transition() {
    let (_shutdown_tx, shutdown_rx) = watch::channel(());
    let node = mock_node("/tmp/test_readiness_state_transition", shutdown_rx, None);
    assert!(!node.is_rpc_ready());

    node.set_rpc_ready(true);
    assert!(node.is_rpc_ready());
}

/// build_node_with_rpc_server() must produce a Node whose gRPC server is
/// actually reachable — that's the entire point of this builder variant vs
/// plain build_node(), which leaves rpc_server_handle unset.
#[tokio::test]
async fn test_build_node_with_rpc_server_starts_reachable_server() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let listen_address = listener.local_addr().unwrap();
    drop(listener); // free the port for start_rpc_server to bind

    let mut node_config =
        RaftNodeConfig::new().expect("default config").validate().expect("valid config");
    node_config.cluster.listen_address = listen_address;

    let (_shutdown_tx, shutdown_rx) = watch::channel(());
    let _node = MockBuilder::new(shutdown_rx)
        .with_node_config(node_config)
        .build_node_with_rpc_server();

    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        if tokio::net::TcpStream::connect(listen_address).await.is_ok() {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "RPC server never became reachable at {listen_address}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test]
#[traced_test]
async fn test_run_sequence_with_mock_peers() {
    let (shutdown_tx, shutdown_rx) = watch::channel(());
    let node = mock_node("/tmp/test_run_sequence_with_mock_peers", shutdown_rx, None);

    shutdown_tx.send(()).expect("Expect send shutdown successfully");
    let result = node.run().await;
    assert!(result.is_ok());
}

fn prepare_succeed_majority_confirmation() -> (MockRaftLog, MockReplicationCore<MockTypeConfig>) {
    // Initialize the mock object
    let mut replication_handler = MockReplicationCore::<MockTypeConfig>::new();
    let mut raft_log = MockRaftLog::new();
    // The first election now starts at once, so a single-node cluster becomes leader and proposes
    // its noop.
    replication_handler
        .expect_prepare_batch_requests()
        .returning(|_, _, _, _, _, _| Ok(d_engine_core::PrepareResult::default()));

    raft_log.expect_calculate_majority_matched_index().returning(|_, _, _| Some(5));
    raft_log.expect_last_entry_id().return_const(1_u64);
    raft_log.expect_flush().return_once(|| Ok(()));
    raft_log.expect_load_hard_state().returning(|| Ok(None));
    raft_log.expect_save_hard_state().returning(|_| Ok(()));
    raft_log.expect_close().returning(|| ());

    (raft_log, replication_handler)
}

#[tokio::test(start_paused = true)]
#[traced_test] // Enable log capturing
async fn run_success_without_joining() {
    let (_shutdown_tx, shutdown_rx) = watch::channel(());

    // Create mock membership with expectations
    let membership = mock_membership();
    let (raft_log, replication_handler) = prepare_succeed_majority_confirmation();
    // Build node using MockBuilder
    let node = {
        let builder = MockBuilder::new(shutdown_rx.clone())
            .with_membership(membership) // Inject our mock membership
            .with_raft_log(raft_log)
            .with_replication_handler(replication_handler)
            .with_node_config({
                let config = RaftNodeConfig::new().expect("Default config");
                let mut config = config.validate().expect("Validate RaftNodeConfig successfully");
                // Mark as non-joining node
                config.cluster.initial_cluster = vec![
                    NodeMeta {
                        id: 100,
                        address: "127.0.0.1:8080".to_string(),
                        role: Follower as i32,
                        status: NodeStatus::Active as i32,
                    },
                    NodeMeta {
                        id: 200,
                        address: "127.0.0.1:8081".to_string(),
                        role: Follower as i32,
                        status: NodeStatus::Active as i32,
                    },
                ];
                config
            });

        builder.build_node()
    };

    let node = Arc::new(node);
    let node_clone = node.clone();

    // Create shutdown trigger (for terminating raft.run loop)
    let shutdown_tx = _shutdown_tx.clone();

    // Spawn node execution in background
    let handle = tokio::spawn(async move {
        node_clone.run().await.expect("Node run should succeed");
    });

    tokio::time::advance(Duration::from_millis(2)).await;
    // Give some time for execution to start
    tokio::time::sleep(Duration::from_millis(2)).await;

    // Trigger graceful shutdown
    shutdown_tx.send(()).expect("Should send shutdown");

    // Verify node state
    assert!(node.is_rpc_ready(), "Node should be marked ready");

    // Wait for completion
    handle.await.expect("Node task should complete");

    // Verify logs show correct behavior
    assert!(
        logs_contain("Set node RPC server ready: true"),
        "Readiness should be set"
    );
    assert!(
        !logs_contain("Node is joining"),
        "Join cluster should NOT be executed"
    );
}

#[tokio::test(start_paused = true)]
#[traced_test] // Enable log capturing
async fn run_success_with_joining() {
    let (_shutdown_tx, shutdown_rx) = watch::channel(());

    // Create mock membership with expectations
    let membership = mock_membership();

    let mut transport = MockTransport::new();
    transport.expect_pre_warm_connections().returning(|_| Ok(()));
    transport.expect_discover_leader().returning(|_, _, _| {
        Ok(vec![
            d_engine_proto::server::cluster::LeaderDiscoveryResponse {
                leader_id: 3,
                leader_address: "127.0.0.1:8082".to_string(),
                term: 1,
            },
        ])
    });
    transport.expect_join_cluster().returning(|_, _, _, _| {
        Ok(JoinResponse {
            success: true,
            error: "".to_string(),
            config: None,
            config_version: 1,
            snapshot_metadata: None,
            leader_id: 3,
        })
    });
    let (raft_log, replication_handler) = prepare_succeed_majority_confirmation();

    // Build node using MockBuilder
    let node_id = 100;
    let config = {
        let config = RaftNodeConfig::new().expect("Default config");
        let mut config = config.validate().expect("Validate RaftNodeConfig successfully");
        // Mark as non-joining node
        config.cluster.node_id = node_id;
        config.cluster.initial_cluster = vec![
            NodeMeta {
                id: node_id,
                address: "127.0.0.1:8080".to_string(),
                role: Learner as i32,
                status: NodeStatus::Promotable as i32,
            },
            NodeMeta {
                id: 200,
                address: "127.0.0.1:8081".to_string(),
                role: Follower as i32,
                status: NodeStatus::Active as i32,
            },
        ];
        config
    };
    let config_clone = config.clone();
    let node = {
        let builder = MockBuilder::new(shutdown_rx.clone())
            .id(node_id)
            .with_role(RaftRole::Learner(Box::new(LearnerState::new(
                node_id,
                Arc::new(config),
                None,
            ))))
            .with_transport(transport)
            .with_membership(membership)
            .with_raft_log(raft_log)
            .with_replication_handler(replication_handler)
            .with_node_config(config_clone);

        builder.build_node()
    };

    let node = Arc::new(node);
    let node_clone = node.clone();

    // Create shutdown trigger (for terminating raft.run loop)
    let shutdown_tx = _shutdown_tx.clone();

    // Spawn node execution in background
    let handle = tokio::spawn(async move {
        node_clone.run().await.expect("Node run should succeed");
    });

    tokio::time::advance(Duration::from_millis(2)).await;
    // Give some time for execution to start
    tokio::time::sleep(Duration::from_millis(2)).await;

    // Trigger graceful shutdown
    shutdown_tx.send(()).expect("Should send shutdown");

    // Wait for completion
    handle.await.expect("Node task should complete");

    // Verify node state
    assert!(node.is_rpc_ready(), "Node should be marked ready");

    // Verify logs show correct behavior
    assert!(
        logs_contain("Set node RPC server ready: true"),
        "Readiness should be set"
    );
    assert!(
        logs_contain("Learner joining cluster"),
        "Join cluster should be executed for learner nodes"
    );
}

#[tokio::test(start_paused = true)]
#[traced_test] // Enable log capturing
async fn run_fails_on_health_check() {
    let (_shutdown_tx, shutdown_rx) = watch::channel(());

    // The transport probes the voters membership reports
    let mut membership = MockMembership::new();
    membership.expect_voters().returning(Vec::new);
    membership.expect_replication_peers().returning(Vec::new);
    let mut transport = MockTransport::new();
    transport
        .expect_check_cluster_is_ready()
        .times(0..=1) // May be called 0 or 1 times depending on shutdown timing
        .returning(|_| Err(Error::Fatal("Cluster not ready".to_string())));
    transport.expect_pre_warm_connections().times(0).returning(|_| Ok(()));
    // Build node using MockBuilder
    let node = {
        let builder = MockBuilder::new(shutdown_rx.clone())
            .with_transport(transport)
            .with_membership(membership) // Inject our mock membership
            .with_node_config({
                let config = RaftNodeConfig::new().expect("Default config");
                let mut config = config.validate().expect("Validate RaftNodeConfig successfully");
                // Mark as non-joining node
                config.cluster.initial_cluster = vec![
                    NodeMeta {
                        id: 100,
                        address: "127.0.0.1:8080".to_string(),
                        role: Follower as i32,
                        status: NodeStatus::Active as i32,
                    },
                    NodeMeta {
                        id: 200,
                        address: "127.0.0.1:8081".to_string(),
                        role: Follower as i32,
                        status: NodeStatus::Active as i32,
                    },
                ];
                config
            });

        builder.build_node()
    };

    let node = Arc::new(node);
    let node_clone = node.clone();

    // Create shutdown trigger (for terminating raft.run loop)
    let shutdown_tx = _shutdown_tx.clone();

    // Spawn node execution in background
    let handle = tokio::spawn(async move { node_clone.run().await });

    tokio::time::advance(Duration::from_millis(2)).await;
    // Give some time for execution to start
    tokio::time::sleep(Duration::from_millis(2)).await;

    // Trigger graceful shutdown
    shutdown_tx.send(()).expect("Should send shutdown");

    // Wait for completion
    let result = handle.await.unwrap();
    debug!(?result, "Node execution result");
    // Health check failure should propagate as an error
    assert!(result.is_err(), "Node should fail when health check fails");

    // Verify node state
    assert!(!node.is_rpc_ready(), "Node should not be marked ready");

    // Verify logs show correct behavior
    assert!(
        !logs_contain("Set node RPC server ready: true"),
        "Readiness should be set"
    );
    assert!(
        !logs_contain("Node is joining"),
        "Join cluster should NOT be executed"
    );
    assert!(!logs_contain("Node is running"), "Node should be running");
}

/// Unit tests for Node leader change notification APIs
#[cfg(test)]
mod leader_change_tests {
    use crate::LeaderInfo;
    use crate::node::test_helpers::*;

    #[tokio::test]
    async fn test_leader_change_notifier_subscription() {
        let (node, _shutdown_tx) = create_test_node();

        // Subscribe to leader change notifications
        let rx = node.leader_change_notifier();

        // Initial state should be None (no leader yet)
        assert_eq!(*rx.borrow(), None);
    }

    #[tokio::test]
    async fn test_leader_change_notifier_receives_updates() {
        let (node, _shutdown_tx) = create_test_node_arc();

        // Subscribe to leader change notifications
        let mut rx = node.leader_change_notifier();

        // Simulate leader election by sending to the channel
        let leader_info = LeaderInfo {
            leader_id: 1,
            term: 5,
        };
        node.leader_notifier
            .sender()
            .send(Some(leader_info))
            .expect("Should send leader info");

        // Wait for update
        rx.changed().await.expect("Should receive change notification");

        // Verify received data
        let received = *rx.borrow();
        assert_eq!(received, Some(leader_info));
    }

    #[tokio::test]
    async fn test_multiple_subscribers() {
        let (node, _shutdown_tx) = create_test_node_arc();

        // Create multiple subscribers
        let mut rx1 = node.leader_change_notifier();
        let mut rx2 = node.leader_change_notifier();

        // Send leader info
        let leader_info = LeaderInfo {
            leader_id: 2,
            term: 10,
        };
        node.leader_notifier.sender().send(Some(leader_info)).expect("Should send");

        // Both should receive
        rx1.changed().await.expect("Subscriber 1 should receive");
        rx2.changed().await.expect("Subscriber 2 should receive");

        assert_eq!(*rx1.borrow(), Some(leader_info));
        assert_eq!(*rx2.borrow(), Some(leader_info));
    }

    #[tokio::test]
    async fn test_leader_change_sequence() {
        let (node, _shutdown_tx) = create_test_node_arc();

        let mut rx = node.leader_change_notifier();

        // Leader 1 elected
        let leader1 = LeaderInfo {
            leader_id: 1,
            term: 5,
        };
        node.leader_notifier.sender().send(Some(leader1)).unwrap();
        rx.changed().await.unwrap();
        assert_eq!(*rx.borrow(), Some(leader1));

        // Leader changes to None (during election)
        node.leader_notifier.sender().send(None).unwrap();
        rx.changed().await.unwrap();
        assert_eq!(*rx.borrow(), None);

        // Leader 2 elected
        let leader2 = LeaderInfo {
            leader_id: 2,
            term: 6,
        };
        node.leader_notifier.sender().send(Some(leader2)).unwrap();
        rx.changed().await.unwrap();
        assert_eq!(*rx.borrow(), Some(leader2));
    }

    #[tokio::test]
    async fn test_rpc_ready_and_leader_election_are_independent() {
        let (node, _shutdown_tx) = create_test_node_arc();

        let mut leader_rx = node.leader_change_notifier();

        // Initially both should be false/None
        assert!(!node.is_rpc_ready());
        assert_eq!(*leader_rx.borrow(), None);

        // Set RPC ready — leader channel must not be affected
        node.set_rpc_ready(true);
        assert!(node.is_rpc_ready());
        assert_eq!(*leader_rx.borrow(), None);

        // Elect leader — rpc_ready must remain unchanged
        let leader_info = LeaderInfo {
            leader_id: 1,
            term: 1,
        };
        node.leader_notifier.sender().send_if_modified(|current| {
            *current = Some(leader_info);
            true
        });
        leader_rx.changed().await.expect("Should receive leader change");
        assert_eq!(*leader_rx.borrow(), Some(leader_info));
        assert!(node.is_rpc_ready());
    }
}

/// Unit tests for Node readiness state management
#[cfg(test)]
mod readiness_tests {
    use crate::node::test_helpers::*;

    #[tokio::test]
    async fn test_set_ready_and_server_is_ready() {
        let (node, _shutdown_tx) = create_test_node();

        // Initially not ready
        assert!(!node.is_rpc_ready());

        // Set ready
        node.set_rpc_ready(true);
        assert!(node.is_rpc_ready());

        // Set not ready
        node.set_rpc_ready(false);
        assert!(!node.is_rpc_ready());
    }

    #[tokio::test]
    async fn test_concurrent_set_ready() {
        let (node, _shutdown_tx) = create_test_node_arc();

        let mut handles = vec![];
        for i in 0..10 {
            let node_clone = node.clone();
            let handle = tokio::spawn(async move {
                node_clone.set_rpc_ready(i % 2 == 0);
            });
            handles.push(handle);
        }

        for handle in handles {
            handle.await.expect("Task should not panic");
        }

        // Final state should be deterministic (last write wins)
        // Just verify the method is callable without panic
        let _is_ready = node.is_rpc_ready();
    }
}

/// Unit tests for Node node_id API
#[cfg(test)]
mod node_id_tests {
    use crate::node::test_helpers::*;

    #[tokio::test]
    async fn test_node_id_returns_correct_value() {
        let (node, _shutdown_tx) = create_test_node_with_id(42);
        assert_eq!(node.node_id(), 42);
    }
}

/// Bootstrap strategy tests - core business scenarios
#[cfg(test)]
mod bootstrap_strategy_tests {
    use std::sync::Arc;

    use d_engine_core::MockMembership;
    use d_engine_core::MockRaftLog;
    use d_engine_core::MockReplicationCore;
    use d_engine_core::MockTransport;
    use d_engine_core::MockTypeConfig;
    use d_engine_core::RaftNodeConfig;
    use d_engine_core::RaftRole;
    use d_engine_core::learner_state::LearnerState;
    use d_engine_proto::common::NodeRole::Follower;
    use d_engine_proto::common::NodeRole::Learner;
    use d_engine_proto::common::NodeStatus;
    use d_engine_proto::server::cluster::JoinResponse;
    use d_engine_proto::server::cluster::NodeMeta;
    use tokio::sync::watch;
    use tracing_test::traced_test;

    use crate::test_utils::MockBuilder;

    fn prepare_mock_raft_log() -> MockRaftLog {
        let mut raft_log = MockRaftLog::new();
        raft_log.expect_last_entry_id().return_const(1_u64);
        raft_log.expect_flush().return_once(|| Ok(()));
        raft_log.expect_load_hard_state().returning(|| Ok(None));
        raft_log.expect_save_hard_state().returning(|_| Ok(()));
        raft_log.expect_close().returning(|| ());
        raft_log
    }

    fn prepare_mock_replication() -> MockReplicationCore<MockTypeConfig> {
        MockReplicationCore::<MockTypeConfig>::new()
    }

    /// Test 1: Learner bootstrap - skip cluster ready check, join cluster
    ///
    /// Verifies:
    /// - check_cluster_is_ready() is NOT called
    /// - set_rpc_ready(true) is called
    /// - join_cluster() is called
    /// - raft.run() is called
    #[tokio::test(start_paused = true)]
    #[traced_test]
    async fn test_learner_bootstrap_success() {
        let (_shutdown_tx, shutdown_rx) = watch::channel(());
        let node_id = 100;

        // Setup mock membership - warmup should be called
        let mut membership = MockMembership::new();
        membership.expect_replication_peers().returning(Vec::new);
        // The learner asks the voters during discovery, then joins the leader at its address.
        membership.expect_voters().returning(Vec::new);
        membership
            .expect_get_address()
            .returning(|id| Some(format!("http://127.0.0.1:{}", 8080 + id)));

        // Setup mock transport for join_cluster
        let mut transport = MockTransport::new();
        transport
            .expect_check_cluster_is_ready()
            .times(0) // Learner does NOT call this
            .returning(|_| Ok(()));
        transport.expect_pre_warm_connections().times(1).returning(|_| Ok(()));
        transport.expect_discover_leader().returning(|_, _, _| {
            Ok(vec![
                d_engine_proto::server::cluster::LeaderDiscoveryResponse {
                    leader_id: 200,
                    leader_address: "127.0.0.1:8081".to_string(),
                    term: 1,
                },
            ])
        });
        transport.expect_join_cluster().returning(|_, _, _, _| {
            Ok(JoinResponse {
                success: true,
                error: "".to_string(),
                config: None,
                config_version: 1,
                snapshot_metadata: None,
                leader_id: 200,
            })
        });

        let config = {
            let cfg = RaftNodeConfig::new().expect("Default config");
            let mut cfg = cfg.validate().expect("Validate RaftNodeConfig successfully");
            cfg.cluster.node_id = node_id;
            cfg.cluster.initial_cluster = vec![
                NodeMeta {
                    id: node_id,
                    address: "127.0.0.1:8080".to_string(),
                    role: Learner as i32,
                    status: NodeStatus::Promotable as i32,
                },
                NodeMeta {
                    id: 200,
                    address: "127.0.0.1:8081".to_string(),
                    role: Follower as i32,
                    status: NodeStatus::Active as i32,
                },
            ];
            cfg
        };
        let config_clone = config.clone();

        let node = {
            let builder = MockBuilder::new(shutdown_rx.clone())
                .id(node_id)
                .with_role(RaftRole::Learner(Box::new(LearnerState::new(
                    node_id,
                    Arc::new(config),
                    None,
                ))))
                .with_transport(transport)
                .with_membership(membership)
                .with_raft_log(prepare_mock_raft_log())
                .with_replication_handler(prepare_mock_replication())
                .with_node_config(config_clone);

            builder.build_node()
        };

        let node = Arc::new(node);
        let node_clone = node.clone();
        let shutdown_tx = _shutdown_tx.clone();

        let handle = tokio::spawn(async move { node_clone.run().await });

        tokio::time::advance(std::time::Duration::from_millis(2)).await;

        // Trigger shutdown
        shutdown_tx.send(()).expect("Should send shutdown");

        // Verify execution completed
        let result = handle.await.expect("Task should complete");
        assert!(result.is_ok(), "Learner bootstrap should succeed");

        // Verify node is ready
        assert!(node.is_rpc_ready(), "Learner should be RPC ready");

        // Verify logs show correct behavior
        assert!(
            logs_contain("Learner node bootstrap initiated"),
            "Should log learner bootstrap start"
        );
        assert!(
            logs_contain("Learner joining cluster"),
            "Should log join_cluster call"
        );
        assert!(
            logs_contain("Set node RPC server ready: true"),
            "Should set RPC ready"
        );
    }

    /// Test 2: Voter bootstrap - wait for cluster ready, then warmup
    ///
    /// Verifies:
    /// - check_cluster_is_ready() IS called
    /// - set_rpc_ready(true) is called AFTER cluster ready
    /// - join_cluster() is NOT called
    /// - raft.run() is called
    #[tokio::test(start_paused = true)]
    #[traced_test]
    async fn test_voter_bootstrap_success() {
        let (_shutdown_tx, shutdown_rx) = watch::channel(());

        // Setup mock membership and transport
        let mut membership = MockMembership::new();
        membership.expect_voters().returning(Vec::new);
        membership.expect_replication_peers().returning(Vec::new);
        let mut transport = MockTransport::new();
        transport.expect_check_cluster_is_ready().times(1).returning(|_| Ok(())); // Cluster is ready
        transport.expect_pre_warm_connections().times(1).returning(|_| Ok(()));

        let node = {
            let builder = MockBuilder::new(shutdown_rx.clone())
                .with_transport(transport)
                .with_membership(membership)
                .with_raft_log(prepare_mock_raft_log())
                .with_replication_handler(prepare_mock_replication())
                .with_node_config({
                    let cfg = RaftNodeConfig::new().expect("Default config");
                    let mut cfg = cfg.validate().expect("Validate RaftNodeConfig successfully");
                    cfg.cluster.initial_cluster = vec![
                        NodeMeta {
                            id: 100,
                            address: "127.0.0.1:8080".to_string(),
                            role: Follower as i32,
                            status: NodeStatus::Active as i32,
                        },
                        NodeMeta {
                            id: 200,
                            address: "127.0.0.1:8081".to_string(),
                            role: Follower as i32,
                            status: NodeStatus::Active as i32,
                        },
                    ];
                    cfg
                });

            builder.build_node()
        };

        let node = Arc::new(node);
        let node_clone = node.clone();
        let shutdown_tx = _shutdown_tx.clone();

        let handle = tokio::spawn(async move { node_clone.run().await });

        tokio::time::advance(std::time::Duration::from_millis(2)).await;

        // Trigger shutdown
        shutdown_tx.send(()).expect("Should send shutdown");

        // Verify execution completed
        let result = handle.await.expect("Task should complete");
        assert!(result.is_ok(), "Voter bootstrap should succeed");

        // Verify node is ready
        assert!(node.is_rpc_ready(), "Voter should be RPC ready");

        // Verify logs show correct behavior
        assert!(
            logs_contain("Voter node bootstrap initiated"),
            "Should log voter bootstrap start"
        );
        assert!(
            !logs_contain("Node is joining"),
            "Voter should NOT join cluster"
        );
        assert!(
            logs_contain("Set node RPC server ready: true"),
            "Should set RPC ready"
        );
    }

    /// Test 3a: Shutdown graceful handling - Voter
    ///
    /// Verifies:
    /// - Shutdown signal interrupts bootstrap gracefully
    /// - Returns Ok(()) without error
    /// - Logs contain shutdown message
    #[tokio::test(start_paused = true)]
    #[traced_test]
    async fn test_shutdown_during_voter_bootstrap() {
        let (_shutdown_tx, shutdown_rx) = watch::channel(());

        let mut membership = MockMembership::new();
        membership.expect_voters().returning(Vec::new);
        membership.expect_replication_peers().returning(Vec::new);
        let mut transport = MockTransport::new();
        transport.expect_check_cluster_is_ready().times(1).returning(|_| Ok(()));
        transport.expect_pre_warm_connections().times(1).returning(|_| Ok(()));

        let node = {
            let builder = MockBuilder::new(shutdown_rx.clone())
                .with_transport(transport)
                .with_membership(membership)
                .with_node_config({
                    let cfg = RaftNodeConfig::new().expect("Default config");
                    let mut cfg = cfg.validate().expect("Validate RaftNodeConfig successfully");
                    cfg.cluster.initial_cluster = vec![NodeMeta {
                        id: 100,
                        address: "127.0.0.1:8080".to_string(),
                        role: Follower as i32,
                        status: NodeStatus::Active as i32,
                    }];
                    cfg
                });

            builder.build_node()
        };

        let node = Arc::new(node);
        let node_clone = node.clone();
        let shutdown_tx = _shutdown_tx.clone();

        let handle = tokio::spawn(async move { node_clone.run().await });

        // Send shutdown immediately - it will be detected before entering raft main loop
        shutdown_tx.send(()).expect("Should send shutdown");

        // Advance time to let the shutdown signal propagate
        tokio::time::advance(std::time::Duration::from_millis(10)).await;

        let result = handle.await.expect("Task should complete");
        assert!(result.is_ok(), "Should shutdown gracefully");
        assert!(node.is_rpc_ready(), "Node should reach ready state");
        assert!(
            logs_contain("Voter node bootstrap initiated"),
            "Should log voter bootstrap"
        );
    }

    /// Test 3b: Shutdown graceful handling - Learner
    ///
    /// Verifies:
    /// - Learner shutdown returns Ok(())
    /// - join_cluster is attempted
    /// - Logs show learner bootstrap
    #[tokio::test(start_paused = true)]
    #[traced_test]
    async fn test_shutdown_during_learner_bootstrap() {
        let (_shutdown_tx, shutdown_rx) = watch::channel(());
        let node_id = 100;

        let mut membership = MockMembership::new();
        membership.expect_replication_peers().returning(Vec::new);
        // The learner asks the voters during discovery, then joins the leader at its address.
        membership.expect_voters().returning(Vec::new);
        membership
            .expect_get_address()
            .returning(|id| Some(format!("http://127.0.0.1:{}", 8080 + id)));

        let mut transport = MockTransport::new();
        transport
            .expect_check_cluster_is_ready()
            .times(0) // Learner does NOT call this
            .returning(|_| Ok(()));
        transport.expect_pre_warm_connections().times(1).returning(|_| Ok(()));
        transport.expect_discover_leader().returning(|_, _, _| {
            Ok(vec![
                d_engine_proto::server::cluster::LeaderDiscoveryResponse {
                    leader_id: 200,
                    leader_address: "127.0.0.1:8081".to_string(),
                    term: 1,
                },
            ])
        });
        transport.expect_join_cluster().returning(|_, _, _, _| {
            Ok(JoinResponse {
                success: true,
                error: "".to_string(),
                config: None,
                config_version: 1,
                snapshot_metadata: None,
                leader_id: 200,
            })
        });

        let config = {
            let cfg = RaftNodeConfig::new().expect("Default config");
            let mut cfg = cfg.validate().expect("Validate RaftNodeConfig successfully");
            cfg.cluster.node_id = node_id;
            cfg.cluster.initial_cluster = vec![
                NodeMeta {
                    id: node_id,
                    address: "127.0.0.1:8080".to_string(),
                    role: Learner as i32,
                    status: NodeStatus::Promotable as i32,
                },
                NodeMeta {
                    id: 200,
                    address: "127.0.0.1:8081".to_string(),
                    role: Follower as i32,
                    status: NodeStatus::Active as i32,
                },
            ];
            cfg
        };
        let config_clone = config.clone();

        let node = {
            let builder = MockBuilder::new(shutdown_rx.clone())
                .id(node_id)
                .with_role(RaftRole::Learner(Box::new(LearnerState::new(
                    node_id,
                    Arc::new(config),
                    None,
                ))))
                .with_transport(transport)
                .with_membership(membership)
                .with_raft_log(prepare_mock_raft_log())
                .with_replication_handler(prepare_mock_replication())
                .with_node_config(config_clone);

            builder.build_node()
        };

        let node = Arc::new(node);
        let node_clone = node.clone();
        let shutdown_tx = _shutdown_tx.clone();

        let handle = tokio::spawn(async move { node_clone.run().await });

        // Wait for bootstrap to complete (RPC ready is set after cluster ready check)
        while !node.is_rpc_ready() {
            tokio::time::advance(std::time::Duration::from_millis(1)).await;
        }

        // Now send shutdown - it will be detected before entering raft main loop
        shutdown_tx.send(()).expect("Should send shutdown");

        // Advance time to let the shutdown signal propagate and task complete
        tokio::time::advance(std::time::Duration::from_millis(10)).await;

        let result = handle.await.expect("Task should complete");
        assert!(result.is_ok(), "Should shutdown gracefully");
        assert!(node.is_rpc_ready(), "Node should reach ready state");
        assert!(
            logs_contain("Learner node bootstrap initiated"),
            "Should log learner bootstrap"
        );
        assert!(
            logs_contain("Learner joining cluster"),
            "Should log join attempt"
        );
    }
}

/// Shutdown hands committed entries to the state machine worker and then waits for it to finish
/// applying them. That wait must be bounded: a wedged state machine may not hang `run()`.
mod shutdown_apply_wait_tests {
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::Ordering;
    use std::time::Instant;

    use d_engine_core::ApplyResult;
    use d_engine_core::MockStateMachineWriterOps;
    use d_engine_core::StateMachineCommand;
    use d_engine_proto::common::Entry;
    use d_engine_proto::common::EntryPayload;

    use super::*;
    use crate::test_utils::sm_worker_with_writer;

    /// A node whose state machine worker is real and whose writer is `writer`, with one entry
    /// already queued for it to apply when `run()` starts it.
    fn node_applying(
        writer: MockStateMachineWriterOps<MockTypeConfig>,
        timeout_ms: u64,
        shutdown_rx: watch::Receiver<()>,
    ) -> crate::Node<MockTypeConfig> {
        let mut config = RaftNodeConfig::new().expect("default config").validate().expect("valid");
        config.raft.state_machine.shutdown_apply_timeout_ms = timeout_ms;
        let (sm_worker, queue) = sm_worker_with_writer(writer);
        queue
            .send(StateMachineCommand::ApplyEntries {
                sent_at: tokio::time::Instant::now(),
                entries: vec![Entry {
                    index: 1,
                    term: 1,
                    payload: Some(EntryPayload::command(bytes::Bytes::from("data"))),
                }],
            })
            .unwrap();
        MockBuilder::new(shutdown_rx)
            .with_node_config(config)
            .with_sm_worker(sm_worker, queue)
            .build_node()
    }

    /// A state machine worker that never finishes (stuck apply) must not hang shutdown:
    /// `run()` gives up after the configured timeout and says so at ERROR level, because
    /// entries the node reported as committed may then be unapplied until the next start.
    ///
    /// The stuck apply blocks the thread it runs on, so the runtime gets a second thread for the
    /// shutdown timeout to fire on.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[traced_test]
    async fn test_run_shutdown_with_stuck_state_machine_returns_after_timeout_and_logs_error() {
        let (shutdown_tx, shutdown_rx) = watch::channel(());
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let release_rx = std::sync::Mutex::new(release_rx);
        let mut writer = MockStateMachineWriterOps::new();
        writer.expect_apply_chunk().returning(move |entries| {
            let _ = release_rx.lock().unwrap().recv(); // blocks until the test releases it
            Ok(entries.iter().map(|e| ApplyResult::success(e.index)).collect())
        });
        let node = node_applying(writer, 300, shutdown_rx);

        shutdown_tx.send(()).unwrap();
        let started = Instant::now();
        let result = tokio::time::timeout(Duration::from_secs(5), node.run())
            .await
            .expect("run() hung on a stuck state machine worker; the wait must be bounded");
        let elapsed = started.elapsed();
        let _ = release_tx.send(());

        assert!(
            result.is_ok(),
            "timeout while draining must not turn shutdown into a panic"
        );
        assert!(
            elapsed >= Duration::from_millis(250),
            "returned after {elapsed:?}: gave up before the configured timeout"
        );
        logs_assert(|lines: &[&str]| {
            lines
                .iter()
                .any(|l| l.contains("ERROR") && l.to_lowercase().contains("state machine"))
                .then_some(())
                .ok_or_else(|| "no ERROR log about the state machine apply timeout".to_string())
        });
    }

    /// A healthy worker that needs a moment to finish applying must be waited for
    /// (that is the whole guarantee), and no error is logged.
    #[tokio::test]
    #[traced_test]
    async fn test_run_shutdown_waits_for_state_machine_that_finishes_within_timeout() {
        let (shutdown_tx, shutdown_rx) = watch::channel(());
        let applied = Arc::new(AtomicBool::new(false));
        let applied_in_worker = applied.clone();
        let mut writer = MockStateMachineWriterOps::new();
        writer.expect_apply_chunk().returning(move |entries| {
            std::thread::sleep(Duration::from_millis(300));
            applied_in_worker.store(true, Ordering::SeqCst);
            Ok(entries.iter().map(|e| ApplyResult::success(e.index)).collect())
        });
        let node = node_applying(writer, 5_000, shutdown_rx);

        shutdown_tx.send(()).unwrap();
        node.run().await.expect("shutdown ok");

        assert!(
            applied.load(Ordering::SeqCst),
            "run() returned before the worker finished applying"
        );
        logs_assert(|lines: &[&str]| {
            match lines
                .iter()
                .find(|l| l.contains("ERROR") && l.to_lowercase().contains("state machine"))
            {
                Some(l) => Err(format!("unexpected error log: {l}")),
                None => Ok(()),
            }
        });
    }
}

/// The state machine worker is a task started by `run()`. Whatever ends
/// `run()`, that task must not outlive it: it holds the state machine
/// (and with it the storage lock), so a leaked worker blocks restarting on the same data dir.
mod sm_worker_lifecycle_tests {
    use std::time::Instant;

    use super::*;
    use crate::FileStateMachine;
    use crate::FileStorageEngine;
    use crate::network::grpc::grpc_transport::GrpcTransport;
    use crate::node::NodeBuilder;

    /// `true` once the node's worker has been stopped and joined.
    fn sm_worker_stopped(node: &crate::Node<impl d_engine_core::TypeConfig>) -> bool {
        format!("{:?}", node.sm_worker).contains("Stopped")
    }

    /// Business scenario: an embedder starts a 3-node cluster member whose peers are down. Start-up
    /// gives up at `startup_quorum_timeout` and `run()` returns an error, but the embedder still
    /// holds the engine (so the shutdown signal is NOT sent or dropped) and will retry.
    ///
    /// Purpose: after `run()` fails during bootstrap, the state machine worker must have stopped.
    /// Before the fix nobody told it to stop, so it stayed blocked forever, holding the state
    /// machine.
    #[tokio::test]
    async fn test_run_failing_during_bootstrap_stops_sm_worker() {
        let temp_dir = tempfile::tempdir().unwrap();
        let (_shutdown_tx, shutdown_rx) = watch::channel(());

        let mut config = RaftNodeConfig::new().unwrap().validate().unwrap();
        config.cluster.node_id = 1;
        config.cluster.initial_cluster = (1..=3u32)
            .map(|id| NodeMeta {
                id,
                // Nothing listens on these ports: peers 2 and 3 are unreachable.
                address: format!("127.0.0.1:{}", 1 + id),
                role: Follower as i32,
                status: NodeStatus::Active as i32,
            })
            .collect();
        config.raft.membership.startup_quorum_timeout = Duration::from_millis(200);

        let storage =
            Arc::new(FileStorageEngine::new(temp_dir.path().join("storage")).expect("storage"));
        let sm = FileStateMachine::new(temp_dir.path().join("sm")).await.expect("sm");
        let transport = GrpcTransport::new(config.cluster.node_id, config.clone());
        let node = NodeBuilder::<FileStorageEngine, FileStateMachine>::from_node_config(
            temp_dir.path(),
            config,
            shutdown_rx,
        )
        .storage_engine(storage)
        .state_machine(sm)
        .transport(transport)
        .build()
        .await
        .expect("build")
        .node
        .expect("node built");

        let result = tokio::time::timeout(Duration::from_secs(10), node.run())
            .await
            .expect("run() must give up at startup_quorum_timeout");
        assert!(
            result.is_err(),
            "bootstrap should fail with unreachable peers"
        );

        let deadline = Instant::now() + Duration::from_secs(2);
        let stopped = loop {
            let stopped = sm_worker_stopped(&node);
            if stopped || Instant::now() > deadline {
                break stopped;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        };
        assert!(
            stopped,
            "the state machine worker is still running after run() failed during bootstrap"
        );
    }

    /// Business scenario: an embedder drops its `EmbeddedEngine` without calling `stop()`. The
    /// shutdown sender is dropped with it, which the Raft loop treats as a shutdown request.
    ///
    /// Purpose: guard for the safety net that must survive any change to how the worker is
    /// stopped: a running node whose shutdown sender is dropped must still end `run()` and leave
    /// no state machine worker behind.
    #[tokio::test]
    async fn test_run_stops_sm_worker_when_shutdown_sender_is_dropped() {
        let temp_dir = tempfile::tempdir().unwrap();
        let (shutdown_tx, shutdown_rx) = watch::channel(());
        let config = RaftNodeConfig::new().unwrap().validate().unwrap();

        let storage =
            Arc::new(FileStorageEngine::new(temp_dir.path().join("storage")).expect("storage"));
        let sm = FileStateMachine::new(temp_dir.path().join("sm")).await.expect("sm");
        let transport = GrpcTransport::new(config.cluster.node_id, config.clone());
        let node = NodeBuilder::<FileStorageEngine, FileStateMachine>::from_node_config(
            temp_dir.path(),
            config,
            shutdown_rx,
        )
        .storage_engine(storage)
        .state_machine(sm)
        .transport(transport)
        .build()
        .await
        .expect("build")
        .node
        .expect("node built");

        let running = tokio::spawn({
            let node = node.clone();
            async move { node.run().await }
        });
        tokio::time::sleep(Duration::from_millis(300)).await;
        drop(shutdown_tx);

        let result = tokio::time::timeout(Duration::from_secs(10), running)
            .await
            .expect("run() must end once the shutdown sender is dropped")
            .expect("run() task must not panic");
        assert!(
            result.is_ok(),
            "shutdown by dropping the sender is a clean stop"
        );
        assert!(
            sm_worker_stopped(&node),
            "the state machine worker is still running after run() ended"
        );
    }

    /// Business scenario: `run()` fails at its first bootstrap step (the cluster is not ready),
    /// after the worker was started but before it applied anything.
    ///
    /// Purpose: the unconditional tail still runs and hands the state machine back closed even
    /// though the worker never applied an entry, because a handle the developer shares may keep
    /// it alive.
    #[tokio::test]
    async fn test_run_failing_before_anything_is_applied_still_closes_the_state_machine() {
        let closed = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = closed.clone();
        let mut writer = d_engine_core::MockStateMachineWriterOps::new();
        writer.expect_close().returning(move || {
            counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(())
        });
        let (_shutdown_tx, shutdown_rx) = watch::channel(());
        let (sm_worker, queue) = crate::test_utils::sm_worker_with_writer(writer);
        let mut membership = MockMembership::new();
        membership.expect_voters().returning(Vec::new);
        membership.expect_replication_peers().returning(Vec::new);
        let mut transport = MockTransport::new();
        transport
            .expect_check_cluster_is_ready()
            .returning(|_| Err(Error::Fatal("Cluster not ready".to_string())));
        let node = MockBuilder::new(shutdown_rx)
            .with_membership(membership)
            .with_transport(transport)
            .with_sm_worker(sm_worker, queue)
            .build_node();

        let result = tokio::time::timeout(Duration::from_secs(5), node.run())
            .await
            .expect("run() must give up when the cluster is not ready");

        assert!(
            result.is_err(),
            "a cluster that is not ready must fail run()"
        );
        assert_eq!(
            closed.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "the state machine must be closed by run()'s tail"
        );
    }
}
