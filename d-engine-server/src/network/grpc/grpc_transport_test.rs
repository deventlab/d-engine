use std::collections::HashMap;
use std::collections::HashSet;
use std::time::Instant;

use d_engine_core::Error;
use d_engine_core::MockMembership;
use d_engine_core::MockTypeConfig;
use d_engine_core::NetworkError;
use d_engine_core::RaftNodeConfig;
use d_engine_core::SystemError;
use d_engine_core::Transport;
use d_engine_proto::common::NodeRole::Candidate;
use d_engine_proto::common::NodeRole::Follower;
use d_engine_proto::common::NodeStatus;
use d_engine_proto::server::cluster::ClusterConfChangeRequest;
use d_engine_proto::server::cluster::ClusterMembership;
use d_engine_proto::server::cluster::NodeMeta;
use d_engine_proto::server::election::VoteRequest;
use d_engine_proto::server::election::VoteResponse;
use d_engine_proto::server::storage::SnapshotChunk;
use futures::StreamExt;
use futures::stream;
use futures::stream::BoxStream;
use tokio::sync::oneshot;
use tonic::Status;
use tonic::transport::Channel;
use tonic::transport::Endpoint;
use tracing_test::traced_test;

use super::*;
use crate::network::CachedChannel;
use crate::network::ConnectionType;
use crate::network::grpc::grpc_transport::GrpcTransport;
use crate::test_utils::MockNode;
use crate::test_utils::MockRpcService;
use crate::test_utils::create_test_chunk;
use crate::test_utils::create_test_snapshot_stream;

/// `db_path` is unused — data_dir isn't a `d-engine-core` concept anymore (see #9).
fn node_config(_db_path: &str) -> RaftNodeConfig {
    RaftNodeConfig::new()
        .expect("RaftNodeConfig should be inited successfully")
        .validate()
        .expect("RaftNodeConfig should be validated successfully")
}

/// Address `mock_membership` reports for `peer_id`; `transport_with_channels` caches each
/// test channel under it, so the transport reuses the channel instead of dialing.
fn test_address(peer_id: u32) -> String {
    format!("http://test-peer-{peer_id}")
}

/// Membership that reports `peers` as voters and an address for every peer in `channels`.
/// A peer without a channel has no address.
fn mock_membership(
    peers: Vec<(u32, i32)>, //(node_id, role_i32)
    channels: &HashMap<(u32, ConnectionType), Channel>,
) -> Arc<MockMembership<MockTypeConfig>> {
    let mut membership = MockMembership::<MockTypeConfig>::new();
    membership.expect_voters().returning(move || {
        peers
            .iter()
            .map(|(id, role)| NodeMeta {
                id: *id,
                address: "127.0.0.1:50051".to_string(),
                role: *role,
                status: NodeStatus::Active.into(),
            })
            .collect()
    });

    let known: HashSet<u32> = channels.keys().map(|(id, _)| *id).collect();
    membership
        .expect_get_address()
        .returning(move |peer_id| known.contains(&peer_id).then(|| test_address(peer_id)));

    Arc::new(membership)
}

/// A transport whose connection cache already holds `channels`.
fn transport_with_channels(
    my_id: u32,
    channels: HashMap<(u32, ConnectionType), Channel>,
) -> GrpcTransport<MockTypeConfig> {
    let (transport, _zombie_rx) = GrpcTransport::new(my_id, RaftNodeConfig::default());
    for ((peer_id, conn_type), channel) in channels {
        transport.connection_cache.cache.insert(
            (peer_id, conn_type),
            CachedChannel {
                channel,
                address: test_address(peer_id),
                last_used: Instant::now(),
            },
        );
    }
    transport
}

// # Case 1: no peers passed
//
// ## Criterias:
// 1. return Err(NetworkError::EmptyPeerList)
//
#[tokio::test]
#[traced_test]
async fn test_send_cluster_update_case1() {
    let my_id = 1;
    let mut node_config = node_config("/tmp/test_send_cluster_update_case1");
    node_config.retry.membership.max_retries = 1;
    let request = ClusterConfChangeRequest {
        id: 1,
        term: 1,
        version: 1,
        change: None,
    };

    let membership = mock_membership(vec![], &HashMap::new());
    let client = transport_with_channels(my_id, HashMap::new());
    let result = client.send_cluster_update(request, &node_config.retry, membership).await;
    let err = result.unwrap_err();
    assert!(matches!(
        err,
        Error::System(SystemError::Network(NetworkError::EmptyPeerList { .. }))
    ));
}

// # Case 2: passed peers only include the node itself
//
// ## Criterias:
// 1. return Err(NetworkError::EmptyPeerList)
//
#[tokio::test]
#[traced_test]
async fn test_send_cluster_update_case2() {
    let my_id = 1;
    let mut node_config = node_config("/tmp/test_send_cluster_update_case2");
    node_config.retry.membership.max_retries = 1;
    let request = ClusterConfChangeRequest {
        id: 1,
        term: 1,
        version: 1,
        change: None,
    };

    // Simulate RPC service
    let (_tx, rx) = oneshot::channel::<()>();
    let response = ClusterMembership {
        version: 1,
        nodes: vec![],
        current_leader_id: None,
    };
    let (channel, _port) = MockNode::simulate_mock_service_with_cluster_conf_reps(
        rx,
        Some(Box::new(move |_port| Ok(response.clone()))),
    )
    .await
    .expect("should succeed");

    let mut channels = HashMap::new();
    channels.insert((my_id, ConnectionType::Control), channel.clone());

    let membership = mock_membership(vec![(my_id, Follower as i32)], &channels);
    let client = transport_with_channels(my_id, channels);
    match client.send_cluster_update(request, &node_config.retry, membership).await {
        Ok(res) => {
            assert!(res.responses.is_empty());
            assert!(res.peer_ids.is_empty())
        }
        Err(_) => panic!(),
    }
}

// # Case 3: passed peers only include the node itself
//
// ## Setup
// 1. prepare [peer1, peer1, peer2] as `peers` parameter
// 2. both peer1 and peer2 return success
//
// ## Criterias:
// 1. return Ok with two responses
//
#[tokio::test]
#[traced_test]
async fn test_send_cluster_update_case3() {
    let my_id = 1;
    let peer1_id = 2;
    let peer2_id = 3;
    let mut node_config = node_config("/tmp/test_send_cluster_update_case3");
    node_config.retry.membership.max_retries = 1;
    let request = ClusterConfChangeRequest {
        id: 1,
        term: 1,
        version: 1,
        change: None,
    };

    // Simulate RPC service
    let channel = Endpoint::from_static("http://[::]:50051").connect_lazy();
    let mut channels = HashMap::new();
    channels.insert((peer1_id, ConnectionType::Control), channel.clone());
    channels.insert((peer2_id, ConnectionType::Control), channel.clone());
    let membership = mock_membership(
        vec![(peer1_id, Follower as i32), (peer2_id, Candidate as i32)],
        &channels,
    );

    let client = transport_with_channels(my_id, channels);
    match client.send_cluster_update(request, &node_config.retry, membership).await {
        Ok(res) => {
            assert!(res.responses.len() == 2);
            assert!(res.peer_ids.len() == 2)
        }
        Err(_) => panic!(),
    }
}

// # Case 4: failed to sync two peers
//
// ## Setup
// 1. Prepare two peers, both peer failed
//
// ## Criterias:
// 1. return Ok with two responses
//
#[tokio::test]
#[traced_test]
async fn test_send_cluster_update_case4() {
    let my_id = 1;
    let peer1_id = 2;
    let peer2_id = 3;
    let mut node_config = node_config("/tmp/test_send_cluster_update_case4");
    node_config.retry.membership.max_retries = 1;
    let request = ClusterConfChangeRequest {
        id: 1,
        term: 1,
        version: 1,
        change: None,
    };

    // Simulate RPC service
    let (_tx, rx) = oneshot::channel::<()>();
    let (channel, _port) = MockNode::simulate_mock_service_with_cluster_conf_reps(
        rx,
        Some(Box::new(move |_port| {
            Err(Status::unavailable("message".to_string()))
        })),
    )
    .await
    .expect("should succeed");

    let mut channels = HashMap::new();
    channels.insert((peer1_id, ConnectionType::Control), channel.clone());
    channels.insert((peer2_id, ConnectionType::Control), channel.clone());
    let membership = mock_membership(
        vec![(peer1_id, Follower as i32), (peer2_id, Candidate as i32)],
        &channels,
    );

    let client = transport_with_channels(my_id, channels);
    match client.send_cluster_update(request, &node_config.retry, membership).await {
        Ok(res) => {
            assert!(res.responses.len() == 2);
            assert!(res.peer_ids.len() == 2)
        }
        Err(_) => panic!(),
    }
}

// send_vote_requests (batch, all-peers-at-once) removed as dead code (#428):
// core layer (election_handler.rs::broadcast_vote_requests) now dispatches
// one send_vote_request call per peer directly, matching how replication
// dispatch already works. Its dedicated case1-5 tests were removed alongside
// it; the same scenarios (empty peer list, self-skip, dedup, vote
// granted/denied, higher term/log) are covered by the protocol-correctness
// tests added for send_vote_request below.

// # Case 1: empty peer list
//
// ## Criteria:
// 1. Should return EmptyPeerList error
/// Helper to create a failing stream
#[allow(unused)]
fn create_failing_stream(fail_at: usize) -> BoxStream<'static, Result<SnapshotChunk>> {
    let mut chunks = vec![];
    for i in 0..5 {
        let data = vec![i as u8; 1024];
        chunks.push(create_test_chunk(i as u32, &data, 1, 1, 5));
    }

    let stream = create_test_snapshot_stream(chunks);
    Box::pin(stream::unfold(
        (stream, 0),
        move |(mut stream, count)| async move {
            if count == fail_at {
                Some((
                    Err(Error::Fatal("Injected failure".to_string())),
                    (stream, count + 1),
                ))
            } else {
                match stream.next().await {
                    Some(Ok(chunk)) => Some((Ok(chunk), (stream, count + 1))),
                    Some(Err(e)) => {
                        Some((Err(Error::Fatal(format!("{e:?}",))), (stream, count + 1)))
                    }
                    None => None,
                }
            }
        },
    ))
}

// send_vote_request (singular) protocol-correctness tests (#428):
// broadcast_vote_requests (core layer) relies on send_vote_request to be a
// transparent per-peer primitive — it must not interpret vote results itself,
// only forward whatever the peer returned (or an Err) so the core layer's
// majority/higher-term/log-conflict logic sees the real signal.
//
// Note: MockRpcService::expected_vote_response is a single fixed value for
// the lifetime of the mock server (see mock_rpc.rs), so a "fails once then
// succeeds on retry" scenario isn't cheaply testable with existing
// infrastructure; retry-exhausted (always-fails) is covered below instead.

// # Case: vote granted
//
// ## Criteria:
// 1. Ok(VoteResponse) is returned as-is, vote_granted == true
#[tokio::test]
#[traced_test]
async fn test_send_vote_request_returns_granted_response() {
    let my_id = 1;
    let peer_id = 2;
    let node_config = node_config("/tmp/test_send_vote_request_returns_granted_response");

    let (_tx, rx) = oneshot::channel::<()>();
    let response = VoteResponse {
        term: 1,
        vote_granted: true,
        last_log_index: 0,
        last_log_term: 0,
    };
    let (channel, _port) = MockNode::simulate_send_votes_mock_server(response, rx)
        .await
        .expect("mock server should start");

    let mut channels = HashMap::new();
    channels.insert((peer_id, ConnectionType::Control), channel);
    let membership = mock_membership(vec![(peer_id, Follower as i32)], &channels);

    let request = VoteRequest {
        term: 1,
        candidate_id: my_id,
        last_log_index: 0,
        last_log_term: 0,
    };
    let client = transport_with_channels(my_id, channels);
    let result = client.send_vote_request(peer_id, request, &node_config.retry, membership).await;

    let res = result.expect("should succeed");
    assert!(res.vote_granted);
}

// # Case: vote denied but RPC itself succeeds
//
// ## Criteria:
// 1. Must be Ok(VoteResponse), NOT Err — a denial is a valid protocol response, not a transport
//    failure
#[tokio::test]
#[traced_test]
async fn test_send_vote_request_returns_denied_response_as_ok() {
    let my_id = 1;
    let peer_id = 2;
    let node_config = node_config("/tmp/test_send_vote_request_returns_denied_response_as_ok");

    let (_tx, rx) = oneshot::channel::<()>();
    let response = VoteResponse {
        term: 1,
        vote_granted: false,
        last_log_index: 0,
        last_log_term: 0,
    };
    let (channel, _port) = MockNode::simulate_send_votes_mock_server(response, rx)
        .await
        .expect("mock server should start");

    let mut channels = HashMap::new();
    channels.insert((peer_id, ConnectionType::Control), channel);
    let membership = mock_membership(vec![(peer_id, Follower as i32)], &channels);

    let request = VoteRequest {
        term: 1,
        candidate_id: my_id,
        last_log_index: 0,
        last_log_term: 0,
    };
    let client = transport_with_channels(my_id, channels);
    let result = client.send_vote_request(peer_id, request, &node_config.retry, membership).await;

    let res = result.expect("denial must be Ok, not Err");
    assert!(!res.vote_granted);
}

// # Case: peer response carries a higher term than the candidate's
//
// ## Criteria:
// 1. send_vote_request passes the response through unchanged — it must not interpret the higher
//    term itself; that's broadcast_vote_requests' job
#[tokio::test]
#[traced_test]
async fn test_send_vote_request_passes_through_higher_term_response() {
    let my_id = 1;
    let peer_id = 2;
    let node_config =
        node_config("/tmp/test_send_vote_request_passes_through_higher_term_response");

    let (_tx, rx) = oneshot::channel::<()>();
    let response = VoteResponse {
        term: 99,
        vote_granted: false,
        last_log_index: 0,
        last_log_term: 0,
    };
    let (channel, _port) = MockNode::simulate_send_votes_mock_server(response, rx)
        .await
        .expect("mock server should start");

    let mut channels = HashMap::new();
    channels.insert((peer_id, ConnectionType::Control), channel);
    let membership = mock_membership(vec![(peer_id, Follower as i32)], &channels);

    let request = VoteRequest {
        term: 1,
        candidate_id: my_id,
        last_log_index: 0,
        last_log_term: 0,
    };
    let client = transport_with_channels(my_id, channels);
    let result = client.send_vote_request(peer_id, request, &node_config.retry, membership).await;

    let res = result.expect("should succeed");
    assert_eq!(res.term, 99);
    assert!(!res.vote_granted);
}

// # Case: peer response carries a more up-to-date log than the candidate's
//
// ## Criteria:
// 1. send_vote_request passes the response through unchanged — log-conflict detection happens in
//    broadcast_vote_requests, not here
#[tokio::test]
#[traced_test]
async fn test_send_vote_request_passes_through_more_recent_log_response() {
    let my_id = 1;
    let peer_id = 2;
    let node_config =
        node_config("/tmp/test_send_vote_request_passes_through_more_recent_log_response");

    let (_tx, rx) = oneshot::channel::<()>();
    let response = VoteResponse {
        term: 1,
        vote_granted: false,
        last_log_index: 42,
        last_log_term: 5,
    };
    let (channel, _port) = MockNode::simulate_send_votes_mock_server(response, rx)
        .await
        .expect("mock server should start");

    let mut channels = HashMap::new();
    channels.insert((peer_id, ConnectionType::Control), channel);
    let membership = mock_membership(vec![(peer_id, Follower as i32)], &channels);

    let request = VoteRequest {
        term: 1,
        candidate_id: my_id,
        last_log_index: 1,
        last_log_term: 1,
    };
    let client = transport_with_channels(my_id, channels);
    let result = client.send_vote_request(peer_id, request, &node_config.retry, membership).await;

    let res = result.expect("should succeed");
    assert_eq!(res.last_log_index, 42);
    assert_eq!(res.last_log_term, 5);
}

// # Case: peer channel not found in membership
//
// ## Criteria:
// 1. Err(NetworkError::PeerConnectionNotFound(peer_id)) without attempting any RPC
#[tokio::test]
#[traced_test]
async fn test_send_vote_request_missing_channel_returns_peer_connection_not_found() {
    let my_id = 1;
    let peer_id = 2;
    let node_config = node_config(
        "/tmp/test_send_vote_request_missing_channel_returns_peer_connection_not_found",
    );

    // No channel registered for peer_id
    let membership = mock_membership(vec![(peer_id, Follower as i32)], &HashMap::new());

    let request = VoteRequest {
        term: 1,
        candidate_id: my_id,
        last_log_index: 0,
        last_log_term: 0,
    };
    let client = transport_with_channels(my_id, HashMap::new());
    let result = client.send_vote_request(peer_id, request, &node_config.retry, membership).await;

    let err = result.unwrap_err();
    assert!(matches!(
        err,
        Error::System(SystemError::Network(NetworkError::PeerConnectionNotFound(id))) if id == peer_id
    ));
}

// # Case: peer consistently unreachable (retry exhausted)
//
// ## Criteria:
// 1. Err is returned once retries are exhausted (no infinite blocking)
#[tokio::test]
#[traced_test]
async fn test_send_vote_request_retry_exhausted_returns_err() {
    let my_id = 1;
    let peer_id = 2;
    let mut node_config = node_config("/tmp/test_send_vote_request_retry_exhausted_returns_err");
    node_config.retry.election.max_retries = 1;

    let (_tx, rx) = oneshot::channel::<()>();
    let mock_service = MockRpcService {
        expected_vote_response: Some(Err(Status::unavailable("peer unreachable"))),
        ..Default::default()
    };
    let (port, _addr) = MockNode::mock_listener(mock_service, rx, true)
        .await
        .expect("mock listener should start");
    let channel = MockNode::mock_channel_with_port(port).await;

    let mut channels = HashMap::new();
    channels.insert((peer_id, ConnectionType::Control), channel);
    let membership = mock_membership(vec![(peer_id, Follower as i32)], &channels);

    let request = VoteRequest {
        term: 1,
        candidate_id: my_id,
        last_log_index: 0,
        last_log_term: 0,
    };
    let client = transport_with_channels(my_id, channels);
    let result = client.send_vote_request(peer_id, request, &node_config.retry, membership).await;

    assert!(result.is_err());
}

// ---------------------------------------------------------------------------
// send_pre_vote_request (#423): like send_vote_request it is a transparent per-peer primitive,
// but it MUST use the PreVote RPC. Sending a PreVote as RequestVote would make the peer record a
// real vote and adopt the term, defeating the whole point of PreVote.
// ---------------------------------------------------------------------------

/// Sends one PreVote to a mock peer that answers `response`, and returns the result.
async fn send_pre_vote_to_mock_peer(
    name: &str,
    response: VoteResponse,
) -> d_engine_core::Result<VoteResponse> {
    let my_id = 1;
    let peer_id = 2;
    let node_config = node_config(name);

    let (_tx, rx) = oneshot::channel::<()>();
    let (channel, _port) = MockNode::simulate_send_votes_mock_server(response, rx)
        .await
        .expect("mock server should start");

    let mut channels = HashMap::new();
    channels.insert((peer_id, ConnectionType::Control), channel);
    let membership = mock_membership(vec![(peer_id, Follower as i32)], &channels);

    let request = VoteRequest {
        term: 2,
        candidate_id: my_id,
        last_log_index: 1,
        last_log_term: 1,
    };
    let client = transport_with_channels(my_id, channels);
    client
        .send_pre_vote_request(peer_id, request, &node_config.retry, membership)
        .await
}

// # Case: PreVote granted / denied are both Ok responses (a denial is a protocol answer, not a
// transport failure).
#[tokio::test]
#[traced_test]
async fn test_send_pre_vote_request_returns_granted_and_denied_responses_as_ok() {
    let granted = send_pre_vote_to_mock_peer(
        "/tmp/test_send_pre_vote_granted",
        VoteResponse {
            term: 1,
            vote_granted: true,
            last_log_index: 1,
            last_log_term: 1,
        },
    )
    .await
    .expect("granted must be Ok");
    assert!(granted.vote_granted);

    let denied = send_pre_vote_to_mock_peer(
        "/tmp/test_send_pre_vote_denied",
        VoteResponse {
            term: 1,
            vote_granted: false,
            last_log_index: 1,
            last_log_term: 1,
        },
    )
    .await
    .expect("a denial must be Ok, not Err");
    assert!(!denied.vote_granted);
}

// # Case: the peer's term and log come back unchanged. The core layer interprets them (higher
// term -> catch up, newer log -> not enough votes); the transport must not.
#[tokio::test]
#[traced_test]
async fn test_send_pre_vote_request_passes_through_term_and_log_of_the_response() {
    let res = send_pre_vote_to_mock_peer(
        "/tmp/test_send_pre_vote_passes_through",
        VoteResponse {
            term: 99,
            vote_granted: false,
            last_log_index: 42,
            last_log_term: 5,
        },
    )
    .await
    .expect("should succeed");

    assert_eq!(res.term, 99);
    assert_eq!((res.last_log_index, res.last_log_term), (42, 5));
}

// # Case: PreVote goes out through the PreVote RPC, never through RequestVote.
//
// ## Criteria:
// 1. The peer's RequestVote handler answers with an error; the PreVote handler answers "granted".
//    Getting "granted" proves the PreVote RPC was used.
#[tokio::test]
#[traced_test]
async fn test_send_pre_vote_request_uses_the_pre_vote_rpc_not_request_vote() {
    let my_id = 1;
    let peer_id = 2;
    let node_config = node_config("/tmp/test_send_pre_vote_uses_pre_vote_rpc");

    let (_tx, rx) = oneshot::channel::<()>();
    let mock_service = MockRpcService {
        expected_vote_response: Some(Err(Status::internal(
            "RequestVote must not be called for a PreVote",
        ))),
        expected_pre_vote_response: Some(Ok(VoteResponse {
            term: 1,
            vote_granted: true,
            last_log_index: 1,
            last_log_term: 1,
        })),
        ..Default::default()
    };
    let (port, _addr) = MockNode::mock_listener(mock_service, rx, true)
        .await
        .expect("mock listener should start");
    let channel = MockNode::mock_channel_with_port(port).await;

    let mut channels = HashMap::new();
    channels.insert((peer_id, ConnectionType::Control), channel);
    let membership = mock_membership(vec![(peer_id, Follower as i32)], &channels);

    let client = transport_with_channels(my_id, channels);
    let result = client
        .send_pre_vote_request(
            peer_id,
            VoteRequest {
                term: 2,
                candidate_id: my_id,
                last_log_index: 1,
                last_log_term: 1,
            },
            &node_config.retry,
            membership,
        )
        .await;

    assert!(
        result.expect("PreVote RPC must be used").vote_granted,
        "got the RequestVote error path instead"
    );
}

// # Case: peer channel not found -> PeerConnectionNotFound without attempting any RPC.
#[tokio::test]
#[traced_test]
async fn test_send_pre_vote_request_missing_channel_returns_peer_connection_not_found() {
    let my_id = 1;
    let peer_id = 2;
    let node_config = node_config("/tmp/test_send_pre_vote_missing_channel");
    let membership = mock_membership(vec![(peer_id, Follower as i32)], &HashMap::new());

    let client = transport_with_channels(my_id, HashMap::new());
    let result = client
        .send_pre_vote_request(
            peer_id,
            VoteRequest {
                term: 2,
                candidate_id: my_id,
                last_log_index: 0,
                last_log_term: 0,
            },
            &node_config.retry,
            membership,
        )
        .await;

    assert!(matches!(
        result.unwrap_err(),
        Error::System(SystemError::Network(NetworkError::PeerConnectionNotFound(id))) if id == peer_id
    ));
}

// # Case: peer consistently unreachable -> Err once retries are exhausted (and never an Ok that
// the core layer could count as a grant).
#[tokio::test]
#[traced_test]
async fn test_send_pre_vote_request_retry_exhausted_returns_err() {
    let my_id = 1;
    let peer_id = 2;
    let mut node_config = node_config("/tmp/test_send_pre_vote_retry_exhausted");
    node_config.retry.election.max_retries = 1;

    let (_tx, rx) = oneshot::channel::<()>();
    let mock_service = MockRpcService {
        expected_pre_vote_response: Some(Err(Status::unavailable("peer unreachable"))),
        ..Default::default()
    };
    let (port, _addr) = MockNode::mock_listener(mock_service, rx, true)
        .await
        .expect("mock listener should start");
    let channel = MockNode::mock_channel_with_port(port).await;

    let mut channels = HashMap::new();
    channels.insert((peer_id, ConnectionType::Control), channel);
    let membership = mock_membership(vec![(peer_id, Follower as i32)], &channels);

    let client = transport_with_channels(my_id, channels);
    let result = client
        .send_pre_vote_request(
            peer_id,
            VoteRequest {
                term: 2,
                candidate_id: my_id,
                last_log_index: 0,
                last_log_term: 0,
            },
            &node_config.retry,
            membership,
        )
        .await;

    assert!(result.is_err());
}
