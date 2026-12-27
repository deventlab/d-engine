//! Simulated network: every message between nodes waits here until the driver delivers it.
//!
//! Design decisions (#485, M2):
//!
//! 1. **Every message goes through here**, requests and replies alike. A message that went
//!    around it would arrive when the runtime decides, not when the seed decides.
//! 2. **Held, not forwarded.** A message sent by a node is queued. It reaches the other node
//!    only when the driver calls [`SimNetwork::deliver`].
//! 3. **Contents are never changed.** Raft assumes messages can be lost, delayed, duplicated
//!    or reordered, never altered. Only when, whether and in which order is decided here.
//! 4. **A lost message is a timeout.** The sender waits its retry policy's `timeout_ms` and
//!    gets `DeadlineExceeded`, as with gRPC, so the node takes the same code path as in
//!    production. Retries follow the same policy as the gRPC transport.
//! 5. **The driver moves, the network does not.** Nothing here runs in the background. The
//!    driver calls [`SimNetwork::collect`], then picks one message from
//!    [`SimNetwork::pending`] per step.
//!
//! Replication runs over long-lived streams, as with gRPC. Within one stream, requests keep
//! their order and replies come back in the order the follower finished them; a single stream
//! message cannot be lost on its own, only the whole stream can break
//! ([`SimNetwork::break_stream`]). [`SimNetwork::pending`] lists only the oldest request and
//! the oldest reply of each stream, so the driver cannot reorder within a stream.
//!
//! What is not simulated: the gRPC layer itself, the readiness probe before startup
//! (`check_cluster_is_ready` always succeeds), joining a cluster, leader discovery and
//! snapshots (out of scope for #485, see #502).

use std::collections::BTreeMap;
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use async_trait::async_trait;
use d_engine_core::BackoffPolicy;
use d_engine_core::Error;
use d_engine_core::InboundEvent;
use d_engine_core::NetworkError;
use d_engine_core::ReplicationStream;
use d_engine_core::Result;
use d_engine_core::RetryPolicies;
use d_engine_core::SnapshotConfig;
use d_engine_core::Transport;
use d_engine_proto::server::cluster::JoinRequest;
use d_engine_proto::server::cluster::JoinResponse;
use d_engine_proto::server::cluster::LeaderDiscoveryRequest;
use d_engine_proto::server::cluster::LeaderDiscoveryResponse;
use d_engine_proto::server::cluster::NodeMeta;
use d_engine_proto::server::election::VoteRequest;
use d_engine_proto::server::election::VoteResponse;
use d_engine_proto::server::replication::AppendEntriesRequest;
use d_engine_proto::server::replication::AppendEntriesResponse;
use d_engine_proto::server::storage::SnapshotChunk;
use futures::StreamExt;
use futures::stream::BoxStream;
use rand::Rng;
use rand::seq::IndexedRandom;
use rand_chacha::ChaCha8Rng;
use tokio::sync::mpsc;
use tokio::sync::oneshot;
use tokio::sync::oneshot::error::TryRecvError;
use tokio_stream::wrappers::UnboundedReceiverStream;
use tonic::Code;
use tonic::Status;

/// Identifies one queued message for the whole run.
pub type MessageId = u64;

/// Identifies one replication stream for the whole run.
pub type StreamId = u64;

/// The two election RPCs. Both are one request and one reply.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ElectionRpc {
    PreVote,
    Vote,
}

/// What a queued message is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MessageKind {
    Request(ElectionRpc),
    Reply(ElectionRpc),
    StreamRequest(StreamId),
    StreamReply(StreamId),
}

/// A queued message as the driver sees it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MessageInfo {
    pub id: MessageId,
    pub from: u32,
    pub to: u32,
    pub kind: MessageKind,
}

/// One open replication stream, from the leader `from` to the follower `to`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StreamInfo {
    pub id: StreamId,
    pub from: u32,
    pub to: u32,
}

type VoteReply = std::result::Result<VoteResponse, Status>;
type AppendReply = std::result::Result<AppendEntriesResponse, Status>;

enum Payload {
    Request {
        rpc: ElectionRpc,
        request: VoteRequest,
        reply: oneshot::Sender<VoteReply>,
    },
    Reply {
        value: VoteReply,
        reply: oneshot::Sender<VoteReply>,
    },
    StreamRequest {
        request: AppendEntriesRequest,
    },
    StreamReply {
        value: AppendReply,
    },
}

struct Message {
    info: MessageInfo,
    payload: Payload,
}

/// An election request handed to a node, whose answer has not been collected yet.
struct AwaitingVote {
    rpc: ElectionRpc,
    /// The node that answers.
    from: u32,
    /// The node that asked.
    to: u32,
    answer: oneshot::Receiver<VoteReply>,
    reply: oneshot::Sender<VoteReply>,
}

struct Stream {
    from: u32,
    to: u32,
    requests: mpsc::Receiver<AppendEntriesRequest>,
    replies: mpsc::UnboundedSender<AppendReply>,
    /// Requests handed to the follower, whose answers have not been collected yet.
    awaiting: VecDeque<oneshot::Receiver<AppendReply>>,
}

#[derive(Default)]
struct State {
    next_id: u64,
    inbound: BTreeMap<u32, mpsc::Sender<InboundEvent>>,
    /// In the order messages were sent.
    queue: Vec<Message>,
    awaiting: Vec<AwaitingVote>,
    streams: BTreeMap<StreamId, Stream>,
    /// Reply channels of lost messages, kept open so the sender times out instead of failing
    /// at once.
    lost: Vec<oneshot::Sender<VoteReply>>,

    loss_rate: f64,
}

impl State {
    fn next_id(&mut self) -> u64 {
        self.next_id += 1;
        self.next_id
    }

    fn enqueue(
        &mut self,
        from: u32,
        to: u32,
        kind: impl FnOnce(u64) -> MessageKind,
        payload: Payload,
    ) {
        let id = self.next_id();
        let info = MessageInfo {
            id,
            from,
            to,
            kind: kind(id),
        };
        self.queue.push(Message { info, payload });
    }

    fn take(
        &mut self,
        id: MessageId,
    ) -> Message {
        let position = self
            .queue
            .iter()
            .position(|m| m.info.id == id)
            .unwrap_or_else(|| panic!("message {id} is not queued"));
        self.queue.remove(position)
    }
}

/// The network shared by every node of one simulated cluster.
#[derive(Clone, Default)]
pub struct SimNetwork {
    state: Arc<Mutex<State>>,
}

impl SimNetwork {
    pub fn new() -> Self {
        Self::with_loss_rate(0.0)
    }

    /// A network that loses each message it acts on with probability `loss_rate`.
    pub fn with_loss_rate(loss_rate: f64) -> Self {
        assert!(
            (0.0..=1.0).contains(&loss_rate),
            "loss_rate must be in 0..=1, got {loss_rate}"
        );
        let net = Self::default();
        net.lock().loss_rate = loss_rate;
        net
    }

    /// The transport node `node_id` sends through.
    pub fn transport(
        &self,
        node_id: u32,
    ) -> SimTransport {
        SimTransport {
            me: node_id,
            net: self.clone(),
        }
    }

    /// Lets messages reach `node_id` through `inbound`, the sender
    /// `EmbeddedEngine::start_with_transport` returned for it.
    pub fn register(
        &self,
        node_id: u32,
        inbound: mpsc::Sender<InboundEvent>,
    ) {
        self.lock().inbound.insert(node_id, inbound);
    }

    /// Stops messages from reaching `node_id`, for example after it crashed. A request
    /// delivered to it is answered with `Unavailable`, as by a peer that is not listening.
    pub fn unregister(
        &self,
        node_id: u32,
    ) {
        self.lock().inbound.remove(&node_id);
    }

    /// Moves everything the nodes produced since the last step into the queue: answers to
    /// delivered requests, and requests written to replication streams. Call it before
    /// [`Self::pending`]. The order is fixed: election answers in the order their requests
    /// were delivered, then streams by id.
    pub fn collect(&self) {
        let mut state = self.lock();
        let state = &mut *state;

        let mut still_awaiting = Vec::new();
        for mut awaiting in std::mem::take(&mut state.awaiting) {
            let value = match awaiting.answer.try_recv() {
                Ok(value) => value,
                Err(TryRecvError::Empty) => {
                    still_awaiting.push(awaiting);
                    continue;
                }
                // The node dropped the request without answering, as the gRPC service
                // reports it.
                Err(TryRecvError::Closed) => Err(Status::deadline_exceeded("RPC channel closed")),
            };
            let rpc = awaiting.rpc;
            state.enqueue(
                awaiting.from,
                awaiting.to,
                |_| MessageKind::Reply(rpc),
                Payload::Reply {
                    value,
                    reply: awaiting.reply,
                },
            );
        }
        state.awaiting = still_awaiting;

        let mut collected = Vec::new();
        for (&stream_id, stream) in state.streams.iter_mut() {
            while let Ok(request) = stream.requests.try_recv() {
                collected.push((
                    stream_id,
                    stream.from,
                    stream.to,
                    Payload::StreamRequest { request },
                ));
            }
            let mut still_awaiting = VecDeque::new();
            while let Some(mut answer) = stream.awaiting.pop_front() {
                let value = match answer.try_recv() {
                    Ok(value) => value,
                    Err(TryRecvError::Empty) => {
                        still_awaiting.push_back(answer);
                        continue;
                    }
                    Err(TryRecvError::Closed) => Err(Status::internal("Response channel closed")),
                };
                collected.push((
                    stream_id,
                    stream.to,
                    stream.from,
                    Payload::StreamReply { value },
                ));
            }
            stream.awaiting = still_awaiting;
        }
        for (stream_id, from, to, payload) in collected {
            let kind = match payload {
                Payload::StreamRequest { .. } => MessageKind::StreamRequest(stream_id),
                _ => MessageKind::StreamReply(stream_id),
            };
            state.enqueue(from, to, |_| kind, payload);
        }

        state.lost.retain(|reply| !reply.is_closed());
    }

    /// The messages that may go next, in the order they were sent. Of each stream, only the
    /// oldest request and the oldest reply are listed.
    pub fn pending(&self) -> Vec<MessageInfo> {
        let state = self.lock();
        let mut seen = std::collections::BTreeSet::new();
        state
            .queue
            .iter()
            .map(|m| m.info)
            .filter(|info| match info.kind {
                MessageKind::StreamRequest(stream) => seen.insert((stream, true)),
                MessageKind::StreamReply(stream) => seen.insert((stream, false)),
                _ => true,
            })
            .collect()
    }

    /// The replication streams currently open.
    pub fn streams(&self) -> Vec<StreamInfo> {
        self.lock()
            .streams
            .iter()
            .map(|(&id, s)| StreamInfo {
                id,
                from: s.from,
                to: s.to,
            })
            .collect()
    }

    /// Hands message `id` to its receiver. It must be one of [`Self::pending`].
    pub async fn deliver(
        &self,
        id: MessageId,
    ) {
        assert!(
            self.pending().iter().any(|m| m.id == id),
            "message {id} may not go next"
        );
        let (message, inbound) = {
            let mut state = self.lock();
            let message = state.take(id);
            let inbound = state.inbound.get(&message.info.to).cloned();
            (message, inbound)
        };
        let MessageInfo { from, to, .. } = message.info;

        match message.payload {
            Payload::Request {
                rpc,
                request,
                reply,
            } => {
                let (answer_tx, answer) = oneshot::channel();
                let event = match rpc {
                    ElectionRpc::PreVote => InboundEvent::ReceivePreVoteRequest(request, answer_tx),
                    ElectionRpc::Vote => InboundEvent::ReceiveVoteRequest(request, answer_tx),
                };
                if !send_event(inbound, event).await {
                    let _ = reply.send(Err(Status::unavailable("Service is not ready")));
                    return;
                }
                self.lock().awaiting.push(AwaitingVote {
                    rpc,
                    from: to,
                    to: from,
                    answer,
                    reply,
                });
            }
            Payload::Reply { value, reply } => {
                // The sender may have timed out already: then the reply arrives too late.
                let _ = reply.send(value);
            }
            Payload::StreamRequest { request } => {
                let MessageKind::StreamRequest(stream_id) = message.info.kind else {
                    unreachable!("a stream request always has a stream request kind")
                };
                let (answer_tx, answer) = oneshot::channel();
                let event = InboundEvent::AppendEntries(request, vec![answer_tx]);
                if !send_event(inbound, event).await {
                    self.break_stream(stream_id);
                    return;
                }
                if let Some(stream) = self.lock().streams.get_mut(&stream_id) {
                    stream.awaiting.push_back(answer);
                }
            }
            Payload::StreamReply { value } => {
                let MessageKind::StreamReply(stream_id) = message.info.kind else {
                    unreachable!("a stream reply always has a stream reply kind")
                };
                if let Some(stream) = self.lock().streams.get(&stream_id) {
                    let _ = stream.replies.send(value);
                }
            }
        }
    }

    /// Loses message `id`, an election request or reply. Its sender times out. Stream
    /// messages cannot be lost one by one: use [`Self::break_stream`].
    pub fn drop_message(
        &self,
        id: MessageId,
    ) {
        let mut state = self.lock();
        let message = state.take(id);
        match message.payload {
            Payload::Request { reply, .. } | Payload::Reply { reply, .. } => {
                state.lost.push(reply);
            }
            Payload::StreamRequest { .. } | Payload::StreamReply { .. } => {
                panic!("message {id} belongs to a stream: break the stream instead")
            }
        }
    }

    /// Breaks a replication stream, as a lost connection does. Its queued messages are lost,
    /// the leader's next send fails and its receiver yields `Unavailable`, then ends.
    pub fn break_stream(
        &self,
        id: StreamId,
    ) {
        let mut state = self.lock();
        state.queue.retain(|m| {
            !matches!(m.info.kind,
                MessageKind::StreamRequest(s) | MessageKind::StreamReply(s) if s == id)
        });
        if let Some(stream) = state.streams.remove(&id) {
            let _ = stream.replies.send(Err(Status::unavailable("replication stream broken")));
        }
    }

    /// Picks the next message from the seed and delivers it, or loses it.
    pub async fn deliver_next(
        &self,
        rng: &mut ChaCha8Rng,
    ) -> Option<MessageInfo> {
        self.collect();
        let messages = self.pending();
        let message: Option<&MessageInfo> = messages.choose(rng);
        if let Some(msg) = message {
            let loss_rate = self.lock().loss_rate;
            if rng.random_bool(1.0 - loss_rate) {
                self.deliver(msg.id).await;
            } else {
                match msg.kind {
                    MessageKind::Request(_) | MessageKind::Reply(_) => {
                        self.drop_message(msg.id);
                    }

                    MessageKind::StreamReply(stream) | MessageKind::StreamRequest(stream) => {
                        self.break_stream(stream);
                    }
                }
            }
        }
        message.copied()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().expect("network state lock poisoned")
    }

    fn send_request(
        &self,
        from: u32,
        to: u32,
        rpc: ElectionRpc,
        request: VoteRequest,
    ) -> oneshot::Receiver<VoteReply> {
        let (reply, answer) = oneshot::channel();
        self.lock().enqueue(
            from,
            to,
            |_| MessageKind::Request(rpc),
            Payload::Request {
                rpc,
                request,
                reply,
            },
        );
        answer
    }

    fn open_stream(
        &self,
        from: u32,
        to: u32,
        send_queue_capacity: usize,
    ) -> Option<ReplicationStream> {
        let mut state = self.lock();
        if !state.inbound.contains_key(&to) {
            return None;
        }
        let (sender, requests) = mpsc::channel(send_queue_capacity);
        let (replies, receiver) = mpsc::unbounded_channel();
        let id = state.next_id();
        state.streams.insert(
            id,
            Stream {
                from,
                to,
                requests,
                replies,
                awaiting: VecDeque::new(),
            },
        );
        let receiver: BoxStream<'static, AppendReply> =
            UnboundedReceiverStream::new(receiver).boxed();
        Some(ReplicationStream { sender, receiver })
    }

    /// Changes how likely each message the network acts on is to be lost, from the next message
    /// on. The driver sets it to 0 to let the cluster heal at the end of a run.
    pub fn set_loss_rate(
        &self,
        loss_rate: f64,
    ) {
        assert!(
            (0.0..=1.0).contains(&loss_rate),
            "loss_rate must be in 0..=1, got {loss_rate}"
        );
        self.lock().loss_rate = loss_rate;
    }
}

/// Hands `event` to a node's inbound channel. False when the node is not reachable.
async fn send_event(
    inbound: Option<mpsc::Sender<InboundEvent>>,
    event: InboundEvent,
) -> bool {
    match inbound {
        Some(inbound) => inbound.send(event).await.is_ok(),
        None => false,
    }
}

fn status_error(status: Status) -> Error {
    NetworkError::TonicStatusError(Box::new(status)).into()
}

/// The transport of one node. All of them share one [`SimNetwork`].
#[derive(Clone)]
pub struct SimTransport {
    me: u32,
    net: SimNetwork,
}

impl std::fmt::Debug for SimTransport {
    fn fmt(
        &self,
        f: &mut std::fmt::Formatter<'_>,
    ) -> std::fmt::Result {
        f.debug_struct("SimTransport").field("me", &self.me).finish()
    }
}

impl SimTransport {
    /// Sends one election request, with the timeout and retries of `policy`, as the gRPC
    /// transport does: an attempt with no answer within `timeout_ms` ends as
    /// `DeadlineExceeded`, and only an unreachable peer is asked again.
    async fn election(
        &self,
        rpc: ElectionRpc,
        peer_id: u32,
        request: VoteRequest,
        policy: BackoffPolicy,
    ) -> Result<VoteResponse> {
        let timeout = Duration::from_millis(policy.timeout_ms);
        let max_delay = Duration::from_millis(policy.max_delay_ms);
        let mut delay = Duration::from_millis(policy.base_delay_ms);
        let attempts = policy.max_retries.max(1);

        let mut attempt = 1;
        loop {
            let answer = self.net.send_request(self.me, peer_id, rpc, request);
            let outcome = match tokio::time::timeout(timeout, answer).await {
                Ok(Ok(outcome)) => outcome,
                Ok(Err(_)) => Err(Status::deadline_exceeded("RPC channel closed")),
                Err(_) => Err(Status::deadline_exceeded(format!(
                    "{rpc:?}: no answer within {timeout:?}"
                ))),
            };
            match outcome {
                Err(status) if is_unreachable(&status) && attempt < attempts => {
                    tokio::time::sleep(delay).await;
                    delay = (delay * 2).min(max_delay);
                    attempt += 1;
                }
                outcome => return outcome.map_err(status_error),
            }
        }
    }
}

fn is_unreachable(status: &Status) -> bool {
    matches!(status.code(), Code::Unavailable | Code::DeadlineExceeded)
}

#[async_trait]
impl Transport for SimTransport {
    async fn pre_warm_connections(
        &self,
        _peers: Vec<NodeMeta>,
    ) -> Result<()> {
        Ok(())
    }

    async fn check_cluster_is_ready(
        &self,
        _voters: Vec<NodeMeta>,
    ) -> Result<()> {
        Ok(())
    }

    async fn send_vote_request(
        &self,
        peer_id: u32,
        _peer_address: &str,
        request: VoteRequest,
        retry: &RetryPolicies,
    ) -> Result<VoteResponse> {
        self.election(ElectionRpc::Vote, peer_id, request, retry.election).await
    }

    async fn send_pre_vote_request(
        &self,
        peer_id: u32,
        _peer_address: &str,
        request: VoteRequest,
        retry: &RetryPolicies,
    ) -> Result<VoteResponse> {
        self.election(ElectionRpc::PreVote, peer_id, request, retry.election).await
    }

    async fn join_cluster(
        &self,
        _leader_id: u32,
        _leader_address: &str,
        _request: JoinRequest,
        _retry: BackoffPolicy,
    ) -> Result<JoinResponse> {
        unimplemented!("joining a cluster is not simulated: membership changes are #502")
    }

    async fn discover_leader(
        &self,
        _request: LeaderDiscoveryRequest,
        _voters: Vec<NodeMeta>,
        _rpc_enable_compression: bool,
    ) -> Result<Vec<LeaderDiscoveryResponse>> {
        unimplemented!("leader discovery is not simulated: membership changes are #502")
    }

    async fn send_snapshot(
        &self,
        _peer_id: u32,
        _peer_address: &str,
        _chunks: BoxStream<'static, Result<SnapshotChunk>>,
        _config: SnapshotConfig,
    ) -> Result<()> {
        unimplemented!("snapshots are not simulated: see #502")
    }

    fn forget_peer(
        &self,
        _peer_id: u32,
    ) {
    }

    async fn open_replication_stream(
        &self,
        peer_id: u32,
        _peer_address: &str,
        _compress: bool,
        send_queue_capacity: usize,
    ) -> Result<ReplicationStream> {
        self.net
            .open_stream(self.me, peer_id, send_queue_capacity)
            .ok_or_else(|| status_error(Status::unavailable("peer not reachable")))
    }
}
