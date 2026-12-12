//! Tests for the simulated network. Node 1 sends, node 2 receives; the test plays node 2's
//! Raft loop by reading its inbound channel and answering.
//!
//! | Test | Steps                                                         | Expect                                   |
//! |------|---------------------------------------------------------------|------------------------------------------|
//! | 1    | 1 sends a vote request                                        | queued, node 2 sees nothing yet          |
//! | 2    | deliver it, node 2 answers                                    | answer queued, node 1 still waiting      |
//! | 3    | deliver the answer                                            | node 1 gets node 2's answer              |
//! | 4    | drop the request                                              | node 1 gets DeadlineExceeded at 100ms    |
//! | 5    | deliver, node 2 answers, drop the answer                      | node 1 gets DeadlineExceeded at 100ms    |
//! | 6    | deliver to a node that is not registered                      | node 1 gets Unavailable                  |
//! | 7    | leader writes 2 requests to a stream                          | only the first is pending; then the next |
//! | 8    | follower answers 2 stream requests                            | only one reply pending at a time         |
//! | 9    | drop a stream message                                         | panics: break the stream instead         |
//! | 10   | break a stream                                                | queued messages gone, leader sees error  |
//! | 11   | a lost request with 2 attempts                                | node 1 retries once, then times out      |
//! | 12   | deliver_next with nothing queued                              | None, nothing happens                    |
//! | 13   | deliver_next, loss rate 0                                     | node 2 gets the request                  |
//! | 14   | deliver_next, loss rate 1, on a vote request                  | lost: node 1 times out at 100ms          |
//! | 15   | deliver_next, loss rate 1, on a stream message (2 streams)    | only that message's stream breaks        |
//! | 16   | 6 requests queued, same seed twice                            | same order both times                    |
//! | 17   | 3 requests queued, 32 seeds                                   | the seed changes which goes first        |
//! | 18   | loss rate outside 0..=1                                       | panics at construction                   |

use std::time::Duration;

use d_engine_core::Error;
use d_engine_core::InboundEvent;
use d_engine_core::NetworkError;
use d_engine_core::RetryPolicies;
use d_engine_core::Transport;
use d_engine_proto::server::election::VoteRequest;
use d_engine_proto::server::election::VoteResponse;
use d_engine_proto::server::replication::AppendEntriesRequest;
use d_engine_proto::server::replication::AppendEntriesResponse;
use futures::StreamExt;
use rand::SeedableRng;
use rand_chacha::ChaCha8Rng;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tonic::Code;

use crate::network::ElectionRpc;
use crate::network::MessageKind;
use crate::network::SimNetwork;

const TIMEOUT_MS: u64 = 100;

fn retry(max_retries: usize) -> RetryPolicies {
    let mut retry = RetryPolicies::default();
    retry.election.max_retries = max_retries;
    retry.election.timeout_ms = TIMEOUT_MS;
    retry.election.base_delay_ms = 10;
    retry
}

fn vote_request(term: u64) -> VoteRequest {
    VoteRequest {
        term,
        candidate_id: 1,
        ..Default::default()
    }
}

fn vote_response(term: u64) -> VoteResponse {
    VoteResponse {
        term,
        vote_granted: true,
        ..Default::default()
    }
}

/// A network with node 2 registered; the returned receiver is node 2's inbound channel.
fn network() -> (SimNetwork, mpsc::Receiver<InboundEvent>) {
    network_with_loss_rate(0.0)
}

fn network_with_loss_rate(loss_rate: f64) -> (SimNetwork, mpsc::Receiver<InboundEvent>) {
    let net = SimNetwork::with_loss_rate(loss_rate);
    let (inbound, node2) = mpsc::channel(16);
    net.register(2, inbound);
    (net, node2)
}

/// Registers nodes `2..=last` and has node 1 send each of them a vote request, in that order.
/// The returned receivers keep the nodes' inbound channels open.
async fn votes_to_nodes(
    net: &SimNetwork,
    last: u32,
) -> Vec<mpsc::Receiver<InboundEvent>> {
    let mut inbounds = Vec::new();
    for to in 2..=last {
        let (inbound, receiver) = mpsc::channel(16);
        net.register(to, inbound);
        inbounds.push(receiver);
        let transport = net.transport(1);
        tokio::spawn(async move {
            transport.send_vote_request(to, "", vote_request(7), &retry(1)).await
        });
        tokio::task::yield_now().await;
    }
    inbounds
}

/// The nodes `deliver_next` acts on, step by step, for one seed.
async fn order_for_seed(seed: u64) -> Vec<u32> {
    let net = SimNetwork::new();
    let _inbounds = votes_to_nodes(&net, 7).await;
    let mut rng = ChaCha8Rng::seed_from_u64(seed);
    let mut order = Vec::new();
    while let Some(message) = net.deliver_next(&mut rng).await {
        order.push(message.to);
    }
    order
}

/// The next event node 2 receives. Fails instead of hanging when nothing arrives.
async fn next_event(node2: &mut mpsc::Receiver<InboundEvent>) -> InboundEvent {
    tokio::time::timeout(Duration::from_secs(1), node2.recv())
        .await
        .expect("node 2 received nothing within 1s")
        .expect("node 2's inbound channel is open")
}

/// Node 1 sends a vote request to node 2 in the background.
async fn send_vote(
    net: &SimNetwork,
    max_retries: usize,
) -> JoinHandle<d_engine_core::Result<VoteResponse>> {
    let transport = net.transport(1);
    let handle = tokio::spawn(async move {
        transport.send_vote_request(2, "", vote_request(7), &retry(max_retries)).await
    });
    tokio::task::yield_now().await;
    net.collect();
    handle
}

fn status_code(error: Error) -> Code {
    match error {
        Error::System(d_engine_core::SystemError::Network(NetworkError::TonicStatusError(s))) => {
            s.code()
        }
        other => panic!("expected a gRPC status, got {other:?}"),
    }
}

/// Catches: a request forwarded straight to the receiver instead of waiting for the driver.
#[tokio::test(start_paused = true)]
async fn test_network_request_waits_until_delivered() {
    let (net, mut node2) = network();
    let _sender = send_vote(&net, 1).await;

    let pending = net.pending();

    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].from, 1);
    assert_eq!(pending[0].to, 2);
    assert_eq!(pending[0].kind, MessageKind::Request(ElectionRpc::Vote));
    assert!(
        node2.try_recv().is_err(),
        "node 2 got the request before delivery"
    );
}

/// Catches: an answer that reaches the sender without going through the queue.
#[tokio::test(start_paused = true)]
async fn test_network_answer_waits_until_delivered() {
    let (net, mut node2) = network();
    let sender = send_vote(&net, 1).await;
    net.deliver(net.pending()[0].id).await;
    let InboundEvent::ReceiveVoteRequest(request, answer) = next_event(&mut node2).await else {
        panic!("node 2 did not get a vote request");
    };
    assert_eq!(request.term, 7);
    answer.send(Ok(vote_response(7))).unwrap();
    tokio::task::yield_now().await;

    net.collect();
    let pending = net.pending();

    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].from, 2);
    assert_eq!(pending[0].to, 1);
    assert_eq!(pending[0].kind, MessageKind::Reply(ElectionRpc::Vote));
    assert!(
        !sender.is_finished(),
        "node 1 got the answer before delivery"
    );
}

/// Catches: an answer delivered to the wrong sender, or changed on the way.
#[tokio::test(start_paused = true)]
async fn test_network_delivered_answer_reaches_sender() {
    let (net, mut node2) = network();
    let sender = send_vote(&net, 1).await;
    net.deliver(net.pending()[0].id).await;
    let InboundEvent::ReceiveVoteRequest(_, answer) = next_event(&mut node2).await else {
        panic!("node 2 did not get a vote request");
    };
    answer.send(Ok(vote_response(7))).unwrap();
    net.collect();

    net.deliver(net.pending()[0].id).await;
    let response = sender.await.unwrap().expect("node 1 gets the answer");

    assert_eq!(response, vote_response(7));
}

/// Catches: a lost request failing at once instead of timing out, which sends the node down a
/// path production never takes.
#[tokio::test(start_paused = true)]
async fn test_network_lost_request_times_out() {
    let (net, _node2) = network();
    let start = Instant::now();
    let sender = send_vote(&net, 1).await;

    net.drop_message(net.pending()[0].id);
    let error = sender.await.unwrap().expect_err("a lost request fails");

    assert_eq!(status_code(error), Code::DeadlineExceeded);
    assert_eq!(start.elapsed(), Duration::from_millis(TIMEOUT_MS));
}

/// Catches: a lost answer failing at once instead of timing out.
#[tokio::test(start_paused = true)]
async fn test_network_lost_answer_times_out() {
    let (net, mut node2) = network();
    let start = Instant::now();
    let sender = send_vote(&net, 1).await;
    net.deliver(net.pending()[0].id).await;
    let InboundEvent::ReceiveVoteRequest(_, answer) = next_event(&mut node2).await else {
        panic!("node 2 did not get a vote request");
    };
    answer.send(Ok(vote_response(7))).unwrap();
    net.collect();

    net.drop_message(net.pending()[0].id);
    let error = sender.await.unwrap().expect_err("a lost answer fails");

    assert_eq!(status_code(error), Code::DeadlineExceeded);
    assert_eq!(start.elapsed(), Duration::from_millis(TIMEOUT_MS));
}

/// Catches: a request to a node that is down hanging or vanishing instead of failing as an
/// unreachable peer.
#[tokio::test(start_paused = true)]
async fn test_network_request_to_unregistered_node_is_unavailable() {
    let (net, _node2) = network();
    net.unregister(2);
    let sender = send_vote(&net, 1).await;

    net.deliver(net.pending()[0].id).await;
    let error = sender.await.unwrap().expect_err("node 2 is down");

    assert_eq!(status_code(error), Code::Unavailable);
}

/// Catches: listing every request of a stream, which would let the driver reorder them.
#[tokio::test(start_paused = true)]
async fn test_network_stream_requests_keep_their_order() {
    let (net, mut node2) = network();
    let stream = net.transport(1).open_replication_stream(2, "", false, 16).await.unwrap();
    for prev_log_index in [1, 2] {
        let request = AppendEntriesRequest {
            prev_log_index,
            ..Default::default()
        };
        stream.sender.send(request).await.unwrap();
    }
    net.collect();

    let first = net.pending();
    net.deliver(first[0].id).await;
    let second = net.pending();
    net.deliver(second[0].id).await;

    assert_eq!(first.len(), 1, "only the oldest stream request may go next");
    assert_eq!(second.len(), 1);
    for expected in [1, 2] {
        let InboundEvent::AppendEntries(request, _) = next_event(&mut node2).await else {
            panic!("node 2 did not get an append request");
        };
        assert_eq!(request.prev_log_index, expected);
    }
}

/// Catches: listing every reply of a stream, which would let the driver reorder them.
#[tokio::test(start_paused = true)]
async fn test_network_stream_replies_one_at_a_time() {
    let (net, mut node2) = network();
    let mut stream = net.transport(1).open_replication_stream(2, "", false, 16).await.unwrap();
    for _ in 0..2 {
        stream.sender.send(AppendEntriesRequest::default()).await.unwrap();
    }
    net.collect();
    for _ in 0..2 {
        net.deliver(net.pending()[0].id).await;
    }
    for term in [3, 4] {
        let InboundEvent::AppendEntries(_, mut answers) = next_event(&mut node2).await else {
            panic!("node 2 did not get an append request");
        };
        let answer = answers.pop().unwrap();
        answer.send(Ok(AppendEntriesResponse::success(2, term, None))).unwrap();
    }
    net.collect();

    let first = net.pending();
    net.deliver(first[0].id).await;

    assert_eq!(first.len(), 1, "only the oldest stream reply may go next");
    let reply = stream.receiver.next().await.unwrap().unwrap();
    assert_eq!(reply.term, 3);
}

/// Catches: losing one message of a stream, which TCP never does.
#[tokio::test(start_paused = true)]
#[should_panic(expected = "break the stream instead")]
async fn test_network_drop_stream_message_panics() {
    let (net, _node2) = network();
    let stream = net.transport(1).open_replication_stream(2, "", false, 16).await.unwrap();
    stream.sender.send(AppendEntriesRequest::default()).await.unwrap();
    net.collect();

    net.drop_message(net.pending()[0].id);
}

/// Catches: a broken stream that leaves its messages queued or the leader unaware.
#[tokio::test(start_paused = true)]
async fn test_network_break_stream_drops_messages_and_tells_leader() {
    let (net, _node2) = network();
    let mut stream = net.transport(1).open_replication_stream(2, "", false, 16).await.unwrap();
    stream.sender.send(AppendEntriesRequest::default()).await.unwrap();
    net.collect();

    net.break_stream(net.streams()[0].id);

    assert!(net.pending().is_empty());
    assert!(net.streams().is_empty());
    let status = stream.receiver.next().await.unwrap().expect_err("the stream broke");
    assert_eq!(status.code(), Code::Unavailable);
    assert!(
        stream.receiver.next().await.is_none(),
        "the stream ends after the error"
    );
    assert!(stream.sender.send(AppendEntriesRequest::default()).await.is_err());
}

/// Catches: retries that differ from the gRPC transport's policy.
#[tokio::test(start_paused = true)]
async fn test_network_lost_request_retried_per_policy() {
    let (net, _node2) = network();
    let start = Instant::now();
    let sender = send_vote(&net, 2).await;

    net.drop_message(net.pending()[0].id);
    tokio::time::sleep(Duration::from_millis(TIMEOUT_MS + 10)).await;
    tokio::task::yield_now().await;
    net.collect();
    let retried = net.pending();
    net.drop_message(retried[0].id);
    let error = sender.await.unwrap().expect_err("both attempts are lost");

    assert_eq!(
        retried.len(),
        1,
        "node 1 asks again after the first timeout"
    );
    assert_eq!(status_code(error), Code::DeadlineExceeded);
    assert_eq!(start.elapsed(), Duration::from_millis(2 * TIMEOUT_MS + 10));
}

/// Catches: inventing a message, or panicking, when nothing is queued.
#[tokio::test(start_paused = true)]
async fn test_network_deliver_next_with_nothing_queued_returns_none() {
    let (net, mut node2) = network();
    let mut rng = ChaCha8Rng::seed_from_u64(42);

    let acted = net.deliver_next(&mut rng).await;

    assert_eq!(acted, None);
    assert!(node2.try_recv().is_err());
}

/// Catches: losing messages on a network that must lose none, or returning another message
/// than the one handed over.
#[tokio::test(start_paused = true)]
async fn test_network_deliver_next_without_loss_delivers() {
    let (net, mut node2) = network_with_loss_rate(0.0);
    let _sender = send_vote(&net, 1).await;
    let queued = net.pending()[0];
    let mut rng = ChaCha8Rng::seed_from_u64(42);

    let acted = net.deliver_next(&mut rng).await;

    assert_eq!(acted, Some(queued));
    let InboundEvent::ReceiveVoteRequest(request, _) = next_event(&mut node2).await else {
        panic!("node 2 did not get the vote request");
    };
    assert_eq!(request.term, 7);
    assert!(net.pending().is_empty());
}

/// Catches: delivering on a network that must lose everything, or a lost request failing at
/// once instead of timing out.
#[tokio::test(start_paused = true)]
async fn test_network_deliver_next_with_full_loss_loses_request() {
    let (net, mut node2) = network_with_loss_rate(1.0);
    let start = Instant::now();
    let sender = send_vote(&net, 1).await;
    let queued = net.pending()[0];
    let mut rng = ChaCha8Rng::seed_from_u64(42);

    let acted = net.deliver_next(&mut rng).await;
    let error = sender.await.unwrap().expect_err("the request is lost");

    assert_eq!(acted, Some(queued));
    assert!(node2.try_recv().is_err(), "node 2 got a lost request");
    assert_eq!(status_code(error), Code::DeadlineExceeded);
    assert_eq!(start.elapsed(), Duration::from_millis(TIMEOUT_MS));
}

/// Catches: losing a stream message by breaking another stream, or none, for example by
/// passing the message id where the stream id belongs.
#[tokio::test(start_paused = true)]
async fn test_network_deliver_next_with_full_loss_breaks_only_that_stream() {
    let (net, _node2) = network_with_loss_rate(1.0);
    let (inbound, _node3) = mpsc::channel(16);
    net.register(3, inbound);
    let idle = net.transport(1).open_replication_stream(2, "", false, 16).await.unwrap();
    let mut busy = net.transport(1).open_replication_stream(3, "", false, 16).await.unwrap();
    busy.sender.send(AppendEntriesRequest::default()).await.unwrap();
    let mut rng = ChaCha8Rng::seed_from_u64(42);

    let acted = net.deliver_next(&mut rng).await.expect("one stream message is queued");

    assert_eq!(acted.to, 3);
    let left = net.streams();
    assert_eq!(left.len(), 1, "exactly one stream breaks");
    assert_eq!(
        (left[0].from, left[0].to),
        (1, 2),
        "the idle stream stays open"
    );
    let status = busy.receiver.next().await.unwrap().expect_err("the busy stream broke");
    assert_eq!(status.code(), Code::Unavailable);
    drop(idle);
}

/// Catches: choices that do not come from the seed alone, so a failing seed cannot be
/// replayed.
#[tokio::test(start_paused = true)]
async fn test_network_deliver_next_same_seed_same_order() {
    let first = order_for_seed(42).await;
    let second = order_for_seed(42).await;

    assert_eq!(first.len(), 6, "every queued request is acted on");
    assert_eq!(first, second);
}

/// Catches: ignoring the seed, for example always taking the oldest message, which explores
/// one order only.
#[tokio::test(start_paused = true)]
async fn test_network_deliver_next_seed_changes_order() {
    let mut first_targets = std::collections::BTreeSet::new();
    for seed in 0..32 {
        let net = SimNetwork::new();
        let _inbounds = votes_to_nodes(&net, 4).await;
        let mut rng = ChaCha8Rng::seed_from_u64(seed);
        let first = net.deliver_next(&mut rng).await.expect("3 requests are queued");
        first_targets.insert(first.to);
    }

    assert_eq!(
        first_targets.len(),
        3,
        "over 32 seeds, each of the 3 requests should go first at least once"
    );
}

/// Catches: accepting a loss rate that would only fail later, in the middle of a run.
#[test]
#[should_panic(expected = "loss_rate must be in 0..=1")]
fn test_network_loss_rate_outside_range_panics() {
    let _ = SimNetwork::with_loss_rate(1.5);
}
