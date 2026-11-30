use std::collections::HashMap;
use std::time::Instant;

use d_engine_core::Error;
use d_engine_core::NetworkError;
use d_engine_core::RaftNodeConfig;
use d_engine_core::SystemError;
use d_engine_core::Transport;
use d_engine_proto::server::election::VoteRequest;
use d_engine_proto::server::election::VoteResponse;
use d_engine_proto::server::storage::SnapshotChunk;
use futures::StreamExt;
use futures::stream;
use futures::stream::BoxStream;
use tokio::sync::oneshot;
use tonic::Status;
use tonic::transport::Channel;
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

/// Address the tests pass for `peer_id`; `transport_with_channels` caches each test channel
/// under it, so the transport reuses the channel instead of dialing.
fn test_address(peer_id: u32) -> String {
    format!("http://test-peer-{peer_id}")
}

/// Address of a peer that refuses connections, for the no-cached-channel cases.
const UNREACHABLE_ADDRESS: &str = "http://127.0.0.1:1";

/// A transport whose connection cache already holds `channels`.
fn transport_with_channels(
    my_id: u32,
    channels: HashMap<(u32, ConnectionType), Channel>,
) -> GrpcTransport {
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

    let request = VoteRequest {
        term: 1,
        candidate_id: my_id,
        last_log_index: 0,
        last_log_term: 0,
    };
    let client = transport_with_channels(my_id, channels);
    let result = client
        .send_vote_request(peer_id, &test_address(peer_id), request, &node_config.retry)
        .await;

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

    let request = VoteRequest {
        term: 1,
        candidate_id: my_id,
        last_log_index: 0,
        last_log_term: 0,
    };
    let client = transport_with_channels(my_id, channels);
    let result = client
        .send_vote_request(peer_id, &test_address(peer_id), request, &node_config.retry)
        .await;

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

    let request = VoteRequest {
        term: 1,
        candidate_id: my_id,
        last_log_index: 0,
        last_log_term: 0,
    };
    let client = transport_with_channels(my_id, channels);
    let result = client
        .send_vote_request(peer_id, &test_address(peer_id), request, &node_config.retry)
        .await;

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

    let request = VoteRequest {
        term: 1,
        candidate_id: my_id,
        last_log_index: 1,
        last_log_term: 1,
    };
    let client = transport_with_channels(my_id, channels);
    let result = client
        .send_vote_request(peer_id, &test_address(peer_id), request, &node_config.retry)
        .await;

    let res = result.expect("should succeed");
    assert_eq!(res.last_log_index, 42);
    assert_eq!(res.last_log_term, 5);
}

// # Case: no cached channel and the peer cannot be reached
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

    let request = VoteRequest {
        term: 1,
        candidate_id: my_id,
        last_log_index: 0,
        last_log_term: 0,
    };
    let client = transport_with_channels(my_id, HashMap::new());
    let result = client
        .send_vote_request(peer_id, UNREACHABLE_ADDRESS, request, &node_config.retry)
        .await;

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

    let request = VoteRequest {
        term: 1,
        candidate_id: my_id,
        last_log_index: 0,
        last_log_term: 0,
    };
    let client = transport_with_channels(my_id, channels);
    let result = client
        .send_vote_request(peer_id, &test_address(peer_id), request, &node_config.retry)
        .await;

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

    let request = VoteRequest {
        term: 2,
        candidate_id: my_id,
        last_log_index: 1,
        last_log_term: 1,
    };
    let client = transport_with_channels(my_id, channels);
    client
        .send_pre_vote_request(peer_id, &test_address(peer_id), request, &node_config.retry)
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

    let client = transport_with_channels(my_id, channels);
    let result = client
        .send_pre_vote_request(
            peer_id,
            &test_address(peer_id),
            VoteRequest {
                term: 2,
                candidate_id: my_id,
                last_log_index: 1,
                last_log_term: 1,
            },
            &node_config.retry,
        )
        .await;

    assert!(
        result.expect("PreVote RPC must be used").vote_granted,
        "got the RequestVote error path instead"
    );
}

// # Case: a real vote goes out through the RequestVote RPC, never through PreVote.
//
// A vote sent as PreVote would make the peer answer without recording `voted_for`, so it could
// grant a second candidate in the same term and break election safety.
//
// ## Criteria:
// 1. The peer's PreVote handler answers with an error; the RequestVote handler answers "granted".
//    Getting "granted" proves the RequestVote RPC was used.
#[tokio::test]
#[traced_test]
async fn test_send_vote_request_uses_the_request_vote_rpc_not_pre_vote() {
    let my_id = 1;
    let peer_id = 2;
    let node_config = node_config("/tmp/test_send_vote_uses_request_vote_rpc");

    let (_tx, rx) = oneshot::channel::<()>();
    let mock_service = MockRpcService {
        expected_vote_response: Some(Ok(VoteResponse {
            term: 1,
            vote_granted: true,
            last_log_index: 1,
            last_log_term: 1,
        })),
        expected_pre_vote_response: Some(Err(Status::internal(
            "PreVote must not be called for a RequestVote",
        ))),
        ..Default::default()
    };
    let (port, _addr) = MockNode::mock_listener(mock_service, rx, true)
        .await
        .expect("mock listener should start");
    let channel = MockNode::mock_channel_with_port(port).await;

    let mut channels = HashMap::new();
    channels.insert((peer_id, ConnectionType::Control), channel);

    let client = transport_with_channels(my_id, channels);
    let result = client
        .send_vote_request(
            peer_id,
            &test_address(peer_id),
            VoteRequest {
                term: 2,
                candidate_id: my_id,
                last_log_index: 1,
                last_log_term: 1,
            },
            &node_config.retry,
        )
        .await;

    assert!(
        result.expect("RequestVote RPC must be used").vote_granted,
        "got the PreVote error path instead"
    );
}

// # Case: no cached channel and the peer cannot be reached -> PeerConnectionNotFound without
// attempting any RPC.
#[tokio::test]
#[traced_test]
async fn test_send_pre_vote_request_missing_channel_returns_peer_connection_not_found() {
    let my_id = 1;
    let peer_id = 2;
    let node_config = node_config("/tmp/test_send_pre_vote_missing_channel");

    let client = transport_with_channels(my_id, HashMap::new());
    let result = client
        .send_pre_vote_request(
            peer_id,
            UNREACHABLE_ADDRESS,
            VoteRequest {
                term: 2,
                candidate_id: my_id,
                last_log_index: 0,
                last_log_term: 0,
            },
            &node_config.retry,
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

    let client = transport_with_channels(my_id, channels);
    let result = client
        .send_pre_vote_request(
            peer_id,
            &test_address(peer_id),
            VoteRequest {
                term: 2,
                candidate_id: my_id,
                last_log_index: 0,
                last_log_term: 0,
            },
            &node_config.retry,
        )
        .await;

    assert!(result.is_err());
}
