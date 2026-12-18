use std::sync::Arc;

use d_engine_proto::client::WriteCommand;
use d_engine_proto::common::LogId;
use d_engine_proto::common::NodeRole;
use d_engine_proto::server::cluster::ClusterMembership;
use d_engine_proto::server::cluster::JoinRequest;
use d_engine_proto::server::cluster::LeaderDiscoveryRequest;
use d_engine_proto::server::cluster::MetadataRequest;
use d_engine_proto::server::election::VoteRequest;
use d_engine_proto::server::election::VoteResponse;
use d_engine_proto::server::election::VotedFor;
use d_engine_proto::server::replication::AppendEntriesRequest;
use d_engine_proto::server::replication::AppendEntriesResponse;
use d_engine_proto::server::storage::SnapshotAck;
use d_engine_proto::server::storage::SnapshotChunk;
use d_engine_proto::server::storage::snapshot_ack::ChunkStatus;
use mockall::predicate::eq;
use prost::Message;
use tokio::sync::mpsc;
use tokio::sync::watch;
use tonic::Code;
use tonic::Status;

use crate::AppendResponseWithUpdates;
use crate::ClientCmd;
use crate::Error;
use crate::HardState;
use crate::InboundEvent;
use crate::InternalEvent;
use crate::MockElectionCore;
use crate::MockMembership;
use crate::MockPurgeExecutor;
use crate::MockRaftLog;
use crate::MockReplicationCore;
use crate::MockStateMachineHandler;
use crate::NetworkError;
use crate::NewCommitData;
use crate::RaftContext;
use crate::RaftLog;
use crate::SnapshotApplyResult;
use crate::StateMachineCommand;
use crate::StateMachineCommandSender;
use crate::StateUpdate;
use crate::SystemError;
use crate::client::ClientReadRequest;
use crate::client::ClientResponse;
use crate::client::ClientWriteRequest;
use crate::client::ErrorCode;
use crate::client::LeaderHint;
use crate::config::ReadConsistencyPolicy;
use crate::raft_role::candidate_state::CandidateState;
use crate::raft_role::follower_state::FollowerState;
use crate::raft_role::leader_state::LeaderState;
use crate::raft_role::learner_state::LearnerState;
use crate::raft_role::role_state::RaftRoleState;
use crate::test_utils::mock::MockBuilder;
use crate::test_utils::mock::MockTypeConfig;
use crate::test_utils::mock::mock_membership;
use crate::test_utils::mock::mock_raft_context;
use crate::test_utils::mock::mock_raft_context_with_temp;
use crate::test_utils::mock::mock_raft_log;
use crate::test_utils::node_config;
use tokio::sync::oneshot;

// ============================================================================
// Helper Functions
// ============================================================================

/// Build a mock RaftContext whose `Membership::get_address` resolves only
/// `known_id` -> `known_address`; any other id returns `None`.
///
/// `mock_raft_context_with_temp`'s `peers_meta_option` does NOT wire into
/// `MockMembership` (it only sets `node_config.cluster.initial_cluster`, a
/// config field `MockMembership` never reads) — tests that need
/// `get_address` to resolve must configure it explicitly via
/// `MockBuilder::with_membership`, which is what this helper does.
fn mock_context_with_leader_address(
    graceful_rx: watch::Receiver<()>,
    known_id: u32,
    known_address: &str,
) -> (RaftContext<MockTypeConfig>, tempfile::TempDir) {
    let temp_dir = tempfile::tempdir().expect("Failed to create temp dir");
    let mut node_config = node_config(temp_dir.path().to_str().unwrap());
    node_config.raft.batching.max_batch_size = 1;
    node_config.retry.auto_discovery.timeout_ms = 10;

    let known_address = known_address.to_string();
    let mut membership = mock_membership();
    membership.expect_get_address().returning(move |id| {
        if id == known_id {
            Some(known_address.clone())
        } else {
            None
        }
    });

    let context = MockBuilder::new(graceful_rx)
        .with_node_config(node_config)
        .with_membership(membership)
        .build_context();
    (context, temp_dir)
}

fn create_vote_request_event(
    term: u64,
    candidate_id: u32,
    resp_tx: oneshot::Sender<std::result::Result<VoteResponse, Status>>,
) -> InboundEvent {
    InboundEvent::ReceiveVoteRequest(
        VoteRequest {
            term,
            candidate_id,
            last_log_index: 0,
            last_log_term: 0,
        },
        resp_tx,
    )
}

/// Test: FollowerState drain_read_buffer returns NotLeader error
///
/// Scenario: Call drain_read_buffer() on Follower
/// Expected: Returns NotLeader error (Follower doesn't buffer reads)
#[tokio::test]
async fn test_follower_drain_read_buffer_returns_error() {
    let mut state = FollowerState::<MockTypeConfig>::new(
        1,
        Arc::new(node_config("/tmp/test_follower_drain")),
        None,
        None,
        None,
    );

    // Action: Call drain_read_buffer()
    let result = state.drain_read_buffer();

    // Verify: Returns NotLeader error
    assert!(
        result.is_err(),
        "Follower drain_read_buffer should return error"
    );

    if let Err(e) = result {
        let error_str = format!("{e:?}");
        assert!(
            error_str.contains("NotLeader"),
            "Error should be NotLeader, got: {error_str}"
        );
    }
}

/// Test: FollowerState initialization with fresh start
///
/// Scenario:
/// - First time node startup (no persisted state)
/// - No hard_state from database
/// - No last_applied index
///
/// Expected:
/// - commit_index = 0
/// - current_term = 1 (initial term)
/// - voted_for = None
/// - next_index = None (Follower doesn't track this)
/// - match_index = None (Follower doesn't track this)
/// - noop_log_id returns error (only Leader has this)
///
/// Original: test_new_with_fresh_start
#[tokio::test]
async fn test_new_initializes_fresh_state_correctly() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let (context, _temp_dir) = mock_raft_context_with_temp(graceful_rx, None);

    let node_id = 1;
    let hard_state_from_db = None;
    let last_applied_index_option = None;

    let state = FollowerState::<MockTypeConfig>::new(
        node_id,
        context.node_config.clone(),
        hard_state_from_db,
        last_applied_index_option,
        None,
    );

    assert_eq!(
        state.commit_index(),
        0,
        "Fresh start should have commit_index=0"
    );
    assert_eq!(state.current_term(), 1, "Fresh start should have term=1");
    assert_eq!(
        state.voted_for().unwrap(),
        None,
        "Fresh start should not have voted"
    );
    assert_eq!(
        state.next_index(state.node_id()),
        None,
        "Follower doesn't track next_index"
    );
    assert_eq!(
        state.match_index(state.node_id()),
        None,
        "Follower doesn't track match_index"
    );
    assert!(state.noop_log_id().is_err(), "Only Leader has noop_log_id");
}

/// Test: FollowerState initialization from persisted state (restart)
///
/// Scenario:
/// - Node restarts after crash/shutdown
/// - Has persisted hard_state (term=2, voted_for=node 3)
/// - Has last_applied index = 2
///
/// Expected:
/// - Restores term from hard_state (term=2)
/// - Restores voted_for from hard_state
/// - Sets commit_index = last_applied (2) for safety
///
/// This validates correct state recovery on restart.
///
/// Original: test_new_with_restart
#[tokio::test]
async fn test_new_restores_persisted_state_on_restart() {
    let voted_for = VotedFor {
        voted_for_id: 3,
        voted_for_term: 2,
    };

    let (_graceful_tx, graceful_rx) = watch::channel(());
    let (context, _temp_dir) = mock_raft_context_with_temp(graceful_rx, None);

    let node_id = 1;
    let hard_state_from_db = Some(HardState {
        current_term: 2,
        voted_for: Some(VotedFor {
            voted_for_id: 3,
            voted_for_term: 2,
        }),
    });
    let last_applied_index_option = Some(2);

    let state = FollowerState::<MockTypeConfig>::new(
        node_id,
        context.node_config.clone(),
        hard_state_from_db,
        last_applied_index_option,
        None,
    );

    assert_eq!(
        state.commit_index(),
        2,
        "Should restore commit_index from last_applied"
    );
    assert_eq!(
        state.current_term(),
        2,
        "Should restore term from hard_state"
    );
    assert_eq!(
        state.voted_for().unwrap(),
        Some(voted_for),
        "Should restore voted_for"
    );
    assert!(
        state.noop_log_id().is_err(),
        "Follower doesn't have noop_log_id"
    );
}

/// Test: FollowerState rejects VoteRequest when handle_vote_request returns None
///
/// Scenario:
/// - Follower receives VoteRequest
/// - handle_vote_request returns Ok(StateUpdate { new_voted_for: None, ... })
/// - Vote is rejected (e.g., already voted for different candidate, stale term)
///
/// Expected:
/// - Response with vote_granted=false
/// - No role change
/// - Term unchanged
///
/// Original: test_handle_inbound_event_case1_1
#[tokio::test]
async fn test_handle_vote_request_rejects_when_handler_returns_none() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let (mut context, _temp_dir) = mock_raft_context_with_temp(graceful_rx, None);

    let mut election_handler = MockElectionCore::<MockTypeConfig>::new();
    election_handler.expect_handle_vote_request().times(1).returning(|_, _, _, _| {
        Ok(StateUpdate {
            new_voted_for: None,
            term_update: None,
        })
    });
    context.handlers.election_handler = election_handler;

    let mut state =
        FollowerState::<MockTypeConfig>::new(1, context.node_config.clone(), None, None, None);
    let term_before = state.current_term();

    let (resp_tx, resp_rx) = oneshot::channel();
    let (internal_event_tx, mut internal_event_rx) = mpsc::unbounded_channel();
    let inbound_event = create_vote_request_event(1, 1, resp_tx);

    assert!(
        state
            .handle_inbound_event(inbound_event, &context, internal_event_tx)
            .await
            .is_ok()
    );

    let r = resp_rx.await.unwrap().unwrap();
    assert!(!r.vote_granted, "Should reject vote");
    assert!(internal_event_rx.try_recv().is_err(), "No role change");
    assert_eq!(term_before, state.current_term(), "Term unchanged");
}

/// Test: FollowerState grants VoteRequest when handle_vote_request returns Some
///
/// Scenario:
/// - Follower receives VoteRequest with higher term
/// - handle_vote_request returns Ok(StateUpdate { new_voted_for: Some(...), term_update: Some(100)
///   })
/// - Vote is granted
///
/// Expected:
/// - Response with vote_granted=true
/// - Term updated to 100
/// - No role change (stays Follower)
///
/// Original: test_handle_inbound_event_case1_2
#[tokio::test]
async fn test_handle_vote_request_grants_and_updates_term() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let (mut context, _temp_dir) = mock_raft_context_with_temp(graceful_rx, None);

    let updated_term = 100;
    let mut election_handler = MockElectionCore::<MockTypeConfig>::new();
    election_handler
        .expect_handle_vote_request()
        .times(1)
        .returning(move |_, _, _, _| {
            Ok(StateUpdate {
                new_voted_for: Some(VotedFor {
                    voted_for_id: 1,
                    voted_for_term: 1,
                }),
                term_update: Some(updated_term),
            })
        });
    context.handlers.election_handler = election_handler;

    let mut state =
        FollowerState::<MockTypeConfig>::new(1, context.node_config.clone(), None, None, None);

    let (resp_tx, resp_rx) = oneshot::channel();
    let (internal_event_tx, mut internal_event_rx) = mpsc::unbounded_channel();
    let inbound_event = create_vote_request_event(1, 1, resp_tx);

    assert!(
        state
            .handle_inbound_event(inbound_event, &context, internal_event_tx)
            .await
            .is_ok()
    );

    let r = resp_rx.await.unwrap().unwrap();
    assert!(r.vote_granted, "Should grant vote");
    assert!(
        internal_event_rx.try_recv().is_err(),
        "Should remain Follower"
    );
    assert_eq!(state.current_term(), updated_term, "Term should update");
}

/// Test: Follower persists hard_state BEFORE the vote-granted response is observable
/// to the caller.
///
/// Scenario:
/// - Same setup as test_handle_vote_request_grants_and_updates_term above: Follower grants a vote,
///   term updates to 100.
/// - `RaftLog::save_hard_state` is documented as required "Before voting for a candidate"
///   (raft_log.rs "When to Call") — this is the Raft paper's core safety requirement:
///   currentTerm/votedFor must be durable before the RPC response is sent, otherwise a crash right
///   after responding "yes" can make the node forget it already voted this term and grant a second,
///   conflicting vote after restart (double-voting, breaks election safety).
///
/// Expected:
/// - `save_hard_state` is called exactly once with term=100 and the granted `voted_for`.
/// - The call happens BEFORE `resp_rx` observes the `vote_granted=true` response
#[tokio::test]
async fn test_handle_vote_request_grants_vote_persists_hard_state_before_responding() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let (mut context, _temp_dir) = mock_raft_context_with_temp(graceful_rx, None);

    let updated_term = 100;
    let mut election_handler = MockElectionCore::<MockTypeConfig>::new();
    election_handler
        .expect_handle_vote_request()
        .times(1)
        .returning(move |_, _, _, _| {
            Ok(StateUpdate {
                new_voted_for: Some(VotedFor {
                    voted_for_id: 1,
                    voted_for_term: 1,
                }),
                term_update: Some(updated_term),
            })
        });
    context.handlers.election_handler = election_handler;

    let (resp_tx, resp_rx) = oneshot::channel();
    let resp_rx = Arc::new(std::sync::Mutex::new(resp_rx));
    let resp_rx_for_ordering_check = Arc::clone(&resp_rx);

    // Custom MockRaftLog wired directly into context — NOT mock_raft_log()'s permissive
    // default, whose no-op save_hard_state stub is registered first and (per mockall's
    // FIFO expectation matching) would silently absorb every call before this stricter
    // expectation ever gets a chance to run.
    let mut raft_log = MockRaftLog::new();
    raft_log.expect_last_log_id().returning(|| None);
    raft_log
        .expect_save_hard_state()
        .withf(move |s| {
            // Ordering proof: at the moment save_hard_state runs, the vote-granted
            // response must not have been sent yet — try_recv() on the still-empty
            // broadcast channel returns Err. Mirrors the candidate_state.rs tests;
            // oneshot::Receiver exposes a non-blocking try_recv() in test
            // builds, so the same channel-peek technique applies here too.
            assert!(
                resp_rx_for_ordering_check.lock().unwrap().try_recv().is_err(),
                "save_hard_state must be called BEFORE the vote-granted response is sent"
            );
            s.current_term == updated_term
                && s.voted_for
                    == Some(VotedFor {
                        voted_for_id: 1,
                        voted_for_term: 1,
                    })
        })
        .times(1)
        .returning(|_| Ok(()));
    context.storage.raft_log = Arc::new(raft_log);

    let mut state =
        FollowerState::<MockTypeConfig>::new(1, context.node_config.clone(), None, None, None);

    let (internal_event_tx, mut internal_event_rx) = mpsc::unbounded_channel();
    let inbound_event = create_vote_request_event(1, 1, resp_tx);

    assert!(
        state
            .handle_inbound_event(inbound_event, &context, internal_event_tx)
            .await
            .is_ok()
    );

    // By this point handle_inbound_event has fully completed, so the response (if any)
    // was already sent synchronously — try_recv() should find it immediately.
    let r = resp_rx.lock().unwrap().try_recv().unwrap().unwrap();
    assert!(r.vote_granted, "Should grant vote");
    assert!(
        internal_event_rx.try_recv().is_err(),
        "Should remain Follower"
    );
    assert_eq!(state.current_term(), updated_term, "Term should update");
}

/// Test: Granting a vote resets the election timer.
///
/// Scenario:
/// - Follower's timer is set to an already-expired deadline before the request arrives (simulates
///   "haven't heard from anyone in a while").
/// - `VoteRequest` arrives and is legitimately granted.
///
/// Expected:
/// - After processing, `state.is_timer_expired()` is false — the timer was reset to a fresh future
///   deadline as part of granting the vote, giving the new candidate a fair window to complete its
///   election before this node also times out and starts a competing campaign (see decision doc for
///   ticket #422: this exact gap caused a real election-storm regression, confirmed pre-existing
///   via `git diff` before this test was added).
///
/// Known bug (fixed as of 2026-07-18, ticket #422 follow-up): the vote-granting
/// branch in `handle_inbound_event`'s `ReceiveVoteRequest` arm previously never
/// called `self.reset_timer()`.
#[tokio::test]
async fn test_handle_vote_request_grants_vote_resets_election_timer() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let (mut context, _temp_dir) = mock_raft_context_with_temp(graceful_rx, None);

    // This test only cares about timer behavior, not persistence — use the
    // permissive default raft_log so save_hard_state is a harmless no-op.
    let mut election_handler = MockElectionCore::<MockTypeConfig>::new();
    election_handler
        .expect_handle_vote_request()
        .times(1)
        .returning(move |_, _, _, _| {
            Ok(StateUpdate {
                new_voted_for: Some(VotedFor {
                    voted_for_id: 1,
                    voted_for_term: 1,
                }),
                term_update: Some(100),
            })
        });
    context.handlers.election_handler = election_handler;

    let mut state =
        FollowerState::<MockTypeConfig>::new(1, context.node_config.clone(), None, None, None);

    // Force the timer into an already-expired state before the request arrives.
    state.timer.next_deadline = tokio::time::Instant::now() - tokio::time::Duration::from_millis(1);
    assert!(
        state.is_timer_expired(),
        "precondition: timer must start out expired"
    );

    let (resp_tx, _resp_rx) = oneshot::channel();
    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();
    let inbound_event = create_vote_request_event(1, 1, resp_tx);

    assert!(
        state
            .handle_inbound_event(inbound_event, &context, internal_event_tx)
            .await
            .is_ok()
    );

    assert!(
        !state.is_timer_expired(),
        "granting a vote must reset the election timer — otherwise this node can time out \
         and disrupt the candidate it just voted for before that candidate's first \
         heartbeat arrives"
    );
}

/// Test: A VoteRequest rejected for an illegitimate term does NOT reset the timer.
///
/// Scenario:
/// - VoteRequest carries a term that is not >= this follower's own term (stale candidate), so the
///   request is illegitimate and must be rejected outright.
///
/// Expected:
/// - The timer is untouched. If every incoming VoteRequest reset the timer regardless of
///   legitimacy, a stale/misbehaving peer could keep this node from ever timing out and starting
///   its own election — an availability bug distinct from (but as real as) the missing-reset one
///   above. This is the negative case that proves the fix is scoped correctly, not blanket-applied.
#[tokio::test]
async fn test_handle_vote_request_rejected_does_not_reset_timer() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let (mut context, _temp_dir) = mock_raft_context_with_temp(graceful_rx, None);

    // Illegitimate request — handler rejects it (e.g. stale term), so no vote is granted.
    let mut election_handler = MockElectionCore::<MockTypeConfig>::new();
    election_handler.expect_handle_vote_request().times(1).returning(|_, _, _, _| {
        Ok(StateUpdate {
            new_voted_for: None,
            term_update: None,
        })
    });
    context.handlers.election_handler = election_handler;

    let mut state =
        FollowerState::<MockTypeConfig>::new(1, context.node_config.clone(), None, None, None);

    let deadline_before = state.timer.next_deadline;

    let (resp_tx, _resp_rx) = oneshot::channel();
    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();
    let inbound_event = create_vote_request_event(1, 1, resp_tx);

    assert!(
        state
            .handle_inbound_event(inbound_event, &context, internal_event_tx)
            .await
            .is_ok()
    );

    assert_eq!(
        state.timer.next_deadline, deadline_before,
        "a rejected vote request must NOT reset the timer — otherwise a stale/misbehaving \
         peer could keep this node from ever starting its own election"
    );
}

/// Test: hard_state persists BEFORE `LeaderDiscovered` is observable, on the
/// shared AppendEntries path (role_state.rs::handle_append_entries_request_workflow,
/// used by both Follower and Learner).
///
/// Scenario:
/// - Follower has never seen a leader (`current_leader()` is `None`).
/// - Receives a legitimate AppendEntries from a real leader for the first time.
///
/// Expected:
/// - `save_hard_state` is called with the new term and no vote: a heartbeat records the term
///   only, never the leader as a vote (the leader is kept in memory).
/// - The call happens BEFORE `InternalEvent::LeaderDiscovered` is sent — mirrors the BecomeFollower
///   ordering tests in candidate_state_test.rs, applied here to the notification this codebase uses
///   for `wait_ready()`.
///
/// Known bug (fixed as of 2026-07-18, ticket #422 follow-up): this handler used
/// to send `LeaderDiscovered` before the single consolidated `commit_hard_state`
/// call that replaced the old separate update_voted_for/update_current_term
/// sequence — confirmed via code review during the #422 investigation, not
/// caught by any test until now.
#[tokio::test]
async fn test_handle_append_entries_persists_before_leader_discovered_notification() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let (mut context, _temp_dir) = mock_raft_context_with_temp(graceful_rx, None);

    let follower_term = 1;
    let new_leader_term = follower_term + 1;
    let new_leader_id = 5;

    let mut replication_handler = MockReplicationCore::new();
    replication_handler.expect_handle_append_entries().returning(move |_, _, _| {
        Ok(AppendResponseWithUpdates {
            response: AppendEntriesResponse::success(1, new_leader_term, None),
            commit_index_update: None,
        })
    });
    context.membership = Arc::new(MockMembership::new());
    context.handlers.replication_handler = replication_handler;

    let (internal_event_tx, internal_event_rx) = mpsc::unbounded_channel();
    let internal_event_rx = Arc::new(std::sync::Mutex::new(internal_event_rx));
    let rx_for_ordering_check = Arc::clone(&internal_event_rx);

    let mut raft_log = MockRaftLog::new();
    raft_log.expect_last_entry_id().returning(|| 0);
    raft_log
        .expect_save_hard_state()
        .withf(move |s| {
            // Ordering proof: at the moment save_hard_state runs, LeaderDiscovered
            // must not have been sent yet — try_recv() on the still-empty channel
            // returns Err. Mirrors candidate_state_test.rs's step-down ordering test.
            assert!(
                rx_for_ordering_check.lock().unwrap().try_recv().is_err(),
                "save_hard_state must be called BEFORE LeaderDiscovered is sent"
            );
            s.current_term == new_leader_term && s.voted_for.is_none()
        })
        .times(1)
        .returning(|_| Ok(()));
    context.storage.raft_log = Arc::new(raft_log);

    // Fresh state: never seen a leader, so this AppendEntries is a genuine
    // first discovery and must fire LeaderDiscovered.
    let mut state =
        FollowerState::<MockTypeConfig>::new(1, context.node_config.clone(), None, None, None);
    state.shared_state_mut().update_current_term(follower_term);

    let append_entries_request = AppendEntriesRequest {
        term: new_leader_term,
        leader_id: new_leader_id,
        prev_log_index: 0,
        prev_log_term: 1,
        entries: vec![],
        leader_commit_index: 0,
    };
    let (resp_tx, _resp_rx) = oneshot::channel();
    let inbound_event = InboundEvent::AppendEntries(append_entries_request, vec![resp_tx]);

    assert!(
        state
            .handle_inbound_event(inbound_event, &context, internal_event_tx)
            .await
            .is_ok()
    );

    assert!(
        matches!(
            internal_event_rx.lock().unwrap().try_recv().unwrap(),
            InternalEvent::LeaderDiscovered(id, term) if id == new_leader_id && term == new_leader_term
        ),
        "Should send LeaderDiscovered only after hard_state is durably persisted"
    );
}

/// Test: FollowerState handles vote request error from handler
///
/// Scenario:
/// - Follower receives VoteRequest
/// - handle_vote_request returns Error (e.g., network/system error)
///
/// Expected:
/// - Response with vote_granted=false
/// - handle_inbound_event returns Error
/// - Term unchanged
///
/// Original: test_handle_inbound_event_case1_3
#[tokio::test]
async fn test_handle_vote_request_returns_error_on_handler_failure() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let (mut context, _temp_dir) = mock_raft_context_with_temp(graceful_rx, None);

    let mut election_handler = MockElectionCore::<MockTypeConfig>::new();
    election_handler.expect_handle_vote_request().times(1).returning(|_, _, _, _| {
        Err(Error::System(SystemError::Network(
            NetworkError::SingalSendFailed("".to_string()),
        )))
    });
    context.handlers.election_handler = election_handler;

    let mut state =
        FollowerState::<MockTypeConfig>::new(1, context.node_config.clone(), None, None, None);
    let term_before = state.current_term();

    let (resp_tx, resp_rx) = oneshot::channel();
    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();
    let inbound_event = create_vote_request_event(1, 1, resp_tx);

    assert!(
        state
            .handle_inbound_event(inbound_event, &context, internal_event_tx)
            .await
            .is_err()
    );

    let r = resp_rx.await.unwrap().unwrap();
    assert!(!r.vote_granted, "Should reject on error");
    assert_eq!(state.current_term(), term_before, "Term unchanged");
}

/// Test: FollowerState handles ClusterConf metadata request
///
/// Scenario:
/// - Follower receives MetadataRequest (ClusterConf event)
///
/// Expected:
/// - Returns current cluster membership configuration
///
/// Original: test_handle_inbound_event_case2
#[tokio::test]
async fn test_handle_cluster_conf_metadata_request() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let (mut context, _temp_dir) = mock_raft_context_with_temp(graceful_rx, None);

    let mut membership = MockMembership::new();
    membership.expect_retrieve_cluster_membership_config().times(1).returning(
        |_current_leader_id| ClusterMembership {
            version: 1,
            nodes: vec![],
            current_leader_id: None,
        },
    );
    context.membership = Arc::new(membership);

    let mut state =
        FollowerState::<MockTypeConfig>::new(1, context.node_config.clone(), None, None, None);

    let (resp_tx, resp_rx) = oneshot::channel();
    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();
    let inbound_event = InboundEvent::ClusterConf(MetadataRequest {}, resp_tx);

    assert!(
        state
            .handle_inbound_event(inbound_event, &context, internal_event_tx)
            .await
            .is_ok()
    );

    let m = resp_rx.await.unwrap().unwrap();
    assert_eq!(m.nodes, vec![]);
}

/// Test: FollowerState tick triggers election timeout
///
/// Scenario:
/// - Follower receives tick event
/// - Election timeout has expired (no heartbeat from leader)
///
/// Expected:
/// - Sends BecomeCandidate event
/// - Transitions to Candidate role
///
/// This validates the core Raft rule: Follower starts election
/// when it doesn't hear from leader within election timeout.
///
/// Original: test_tick
#[tokio::test(start_paused = true)]
async fn test_tick_triggers_election_on_timeout() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let (context, _temp_dir) = mock_raft_context_with_temp(graceful_rx, None);

    let mut state =
        FollowerState::<MockTypeConfig>::new(1, context.node_config.clone(), None, None, None);
    let (internal_event_tx, mut internal_event_rx) = mpsc::unbounded_channel();
    let (event_tx, _event_rx) = mpsc::channel(1);

    let election_timeout_max = context.node_config.raft.election.election_timeout_max;
    tokio::time::advance(tokio::time::Duration::from_millis(election_timeout_max + 1)).await;

    assert!(
        state.tick(&internal_event_tx, &event_tx, &context).await.is_ok(),
        "Tick should succeed"
    );

    let r = internal_event_rx.recv().await.unwrap();
    assert!(
        matches!(r, InternalEvent::BecomeCandidate),
        "Should send BecomeCandidate event on timeout"
    );
}

// ============================================================================
// AppendEntries Tests
// ============================================================================

/// Test: FollowerState successfully handles AppendEntries from leader
///
/// Scenario:
/// - Follower (term=1) receives AppendEntries from leader (term=2)
/// - Leader has higher term and new commit index
/// - replication_handler.handle_append_entries returns success
///
/// Expected:
/// 1. Sends LeaderDiscovered event (marks new leader)
/// 2. Updates current_term to leader's term (2)
/// 3. Updates commit_index to new value (2)
/// 4. Returns AppendEntriesResponse with success=true
/// 6. handle_inbound_event returns Ok(())
///
/// This validates the core Raft rule: Follower accepts entries from
/// valid leader and updates its state accordingly.
///
/// Original: test_handle_inbound_event_case4_1
#[tokio::test]
async fn test_handle_append_entries_success_from_new_leader() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let (mut context, _temp_dir) = mock_raft_context_with_temp(graceful_rx, None);

    let follower_term = 1;
    let new_leader_term = follower_term + 1;
    let expect_new_commit = 2;

    // Mock replication handler to return success
    let mut replication_handler = MockReplicationCore::new();
    replication_handler.expect_handle_append_entries().returning(move |_, _, _| {
        Ok(AppendResponseWithUpdates {
            response: AppendEntriesResponse::success(
                1,
                new_leader_term,
                Some(LogId {
                    term: new_leader_term,
                    index: 1,
                }),
            ),
            commit_index_update: Some(expect_new_commit),
        })
    });

    let membership = MockMembership::new();
    context.membership = Arc::new(membership);
    context.handlers.replication_handler = replication_handler;

    let mut state =
        FollowerState::<MockTypeConfig>::new(1, context.node_config.clone(), None, None, None);
    state.shared_state_mut().update_current_term(follower_term);

    // Prepare AppendEntries request from leader
    let append_entries_request = AppendEntriesRequest {
        term: new_leader_term,
        leader_id: 5,
        prev_log_index: 0,
        prev_log_term: 1,
        entries: vec![],
        leader_commit_index: 0,
    };
    let (resp_tx, mut resp_rx) = oneshot::channel();
    let inbound_event = InboundEvent::AppendEntries(append_entries_request, vec![resp_tx]);

    let (internal_event_tx, mut internal_event_rx) = mpsc::unbounded_channel();

    // Action: Handle AppendEntries event
    assert!(
        state
            .handle_inbound_event(inbound_event, &context, internal_event_tx)
            .await
            .is_ok(),
        "handle_inbound_event should succeed"
    );

    // Verify: LeaderDiscovered event sent
    assert!(
        matches!(
            internal_event_rx.try_recv().unwrap(),
            InternalEvent::LeaderDiscovered(5, _)
        ),
        "Should send LeaderDiscovered event"
    );

    // Verify: Term and commit_index updated
    assert_eq!(
        state.current_term(),
        new_leader_term,
        "Should update term to leader's term"
    );
    assert_eq!(
        state.commit_index(),
        expect_new_commit,
        "Should update commit_index"
    );

    // RPO=0 (#446): the success ACK is withheld until durable_index reaches the claimed index.
    assert!(
        resp_rx.try_recv().is_err(),
        "ACK must be withheld until durable_index catches up"
    );

    // Simulate LogFlushed: durable_index advances to 1, releasing the withheld ACK.
    let (flush_tx, _flush_rx) = mpsc::unbounded_channel();
    state.handle_log_flushed(1, &context, &flush_tx).await;

    // Verify: Response with success=true
    let response = resp_rx.await.expect("should receive response").unwrap();
    assert!(response.is_success(), "Response should indicate success");
}

/// Test: the `AppendEntriesResponse` sent back to the leader must report the follower's
/// just-updated term, not whatever term was captured in the `StateSnapshot` before
/// `commit_hard_state` ran.
///
/// # Why this needs its own test
/// `test_handle_append_entries_success_from_new_leader` above hard-codes `new_leader_term`
/// directly into the mocked response, so it never actually reads what
/// `handle_append_entries_request_workflow` (role_state.rs) passes as the `state_snapshot`
/// argument to `handle_append_entries` — it can't catch a caller that passes a stale snapshot.
/// This test's mock instead echoes back `state_snapshot.current_term`, exactly mirroring what
/// the real `ReplicationHandler::handle_append_entries` does
/// (`replication_handler.rs`: `let current_term = state_snapshot.current_term;`), so it's
/// sensitive to whether the caller passes the pre-update or post-update snapshot.
///
/// # Scenario
/// Follower (term=1) receives AppendEntries from a leader at term=2 — its first-ever contact.
///
/// # Expected (RED until fixed)
/// `response.term == 2` — the follower's real term was correctly updated by `commit_hard_state`
/// before responding; the response must reflect that, not the term=1 snapshot taken before it.
#[tokio::test]
async fn test_handle_append_entries_response_reports_updated_term_not_stale_snapshot() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let (mut context, _temp_dir) = mock_raft_context_with_temp(graceful_rx, None);

    let follower_term = 1;
    let new_leader_term = follower_term + 1;

    let mut replication_handler = MockReplicationCore::new();
    replication_handler
        .expect_handle_append_entries()
        .returning(move |_, state_snapshot, _| {
            Ok(AppendResponseWithUpdates {
                response: AppendEntriesResponse::success(1, state_snapshot.current_term, None),
                commit_index_update: None,
            })
        });

    context.membership = Arc::new(MockMembership::new());
    context.handlers.replication_handler = replication_handler;

    let mut state =
        FollowerState::<MockTypeConfig>::new(1, context.node_config.clone(), None, None, None);
    state.shared_state_mut().update_current_term(follower_term);

    let append_entries_request = AppendEntriesRequest {
        term: new_leader_term,
        leader_id: 5,
        prev_log_index: 0,
        prev_log_term: 0,
        entries: vec![],
        leader_commit_index: 0,
    };
    let (resp_tx, resp_rx) = oneshot::channel();
    let inbound_event = InboundEvent::AppendEntries(append_entries_request, vec![resp_tx]);
    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();

    assert!(
        state
            .handle_inbound_event(inbound_event, &context, internal_event_tx)
            .await
            .is_ok(),
        "handle_inbound_event should succeed"
    );

    // No claimed log entry in this batch, so RPO=0 withhold doesn't apply — response is
    // available immediately.
    let response = resp_rx.await.expect("should receive response").unwrap();
    assert_eq!(
        response.term, new_leader_term,
        "AppendEntriesResponse must report the follower's just-updated term ({new_leader_term}), \
         not a StateSnapshot captured before commit_hard_state updated it ({follower_term})"
    );
}

/// Test: FollowerState rejects AppendEntries with stale term
///
/// Scenario:
/// - Follower (term=2) receives AppendEntries from stale leader (term=1)
/// - Request term is lower than follower's term
/// - replication_handler.check_append_entries_request_is_legal is called
///
/// Expected:
/// 1. No events sent (no role change, no commit update)
/// 2. Term unchanged (remains at 2)
/// 3. Returns AppendEntriesResponse with is_higher_term=true
/// 4. handle_inbound_event returns Ok(())
///
/// This validates the core Raft rule: Reject requests with stale term.
///
/// Original: test_handle_inbound_event_case4_2
#[tokio::test]
async fn test_handle_append_entries_rejects_stale_term() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let (mut context, _temp_dir) = mock_raft_context_with_temp(graceful_rx, None);

    let follower_term = 2;
    let stale_leader_term = follower_term - 1;

    // Mock replication handler to check request is legal
    let mut replication_handler = MockReplicationCore::new();
    replication_handler
        .expect_check_append_entries_request_is_legal()
        .returning(move |_, _, _| AppendEntriesResponse::success(1, follower_term, None));

    let membership = MockMembership::new();
    context.membership = Arc::new(membership);
    context.handlers.replication_handler = replication_handler;

    let mut state =
        FollowerState::<MockTypeConfig>::new(1, context.node_config.clone(), None, None, None);
    state.shared_state_mut().update_current_term(follower_term);

    // Prepare AppendEntries request with stale term
    let append_entries_request = AppendEntriesRequest {
        term: stale_leader_term,
        leader_id: 5,
        prev_log_index: 0,
        prev_log_term: 1,
        entries: vec![],
        leader_commit_index: 0,
    };
    let (resp_tx, resp_rx) = oneshot::channel();
    let inbound_event = InboundEvent::AppendEntries(append_entries_request, vec![resp_tx]);

    let (internal_event_tx, mut internal_event_rx) = mpsc::unbounded_channel();

    // Action: Handle AppendEntries event
    assert!(
        state
            .handle_inbound_event(inbound_event, &context, internal_event_tx)
            .await
            .is_ok(),
        "handle_inbound_event should succeed"
    );

    // Verify: No events sent
    assert!(
        internal_event_rx.try_recv().is_err(),
        "Should not send any events"
    );

    // Verify: Term unchanged
    assert_eq!(
        state.current_term(),
        follower_term,
        "Term should remain unchanged"
    );

    // Verify: Response with is_higher_term=true
    let response = resp_rx.await.expect("should receive response").unwrap();
    assert!(
        response.is_higher_term(),
        "Response should indicate higher term"
    );
}

/// Test: AppendEntries rejected for a stale term does NOT reset the election timer.
///
/// Scenario:
/// - Follower (term=2) receives AppendEntries from a stale leader (term=1) — the same
///   illegitimate-sender case as `test_handle_append_entries_rejects_stale_term`.
///
/// Expected:
/// - The timer is untouched. `handle_append_entries_request_workflow` (role_state.rs) currently
///   calls `self.reset_timer()` unconditionally before checking whether the sender's term is stale
///   — so today this test is RED: a rejected, stale-term AppendEntries still resets the timer. If a
///   stale leader keeps sending (each one rejected), this follower's timer never expires and it
///   never starts its own election, even though the real current leader may be unreachable. Same
///   class of bug as `test_handle_vote_request_rejected_does_not_reset_timer` (ticket #422), for
///   AppendEntries instead of VoteRequest.
#[tokio::test]
async fn test_handle_append_entries_rejects_stale_term_does_not_reset_timer() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let (mut context, _temp_dir) = mock_raft_context_with_temp(graceful_rx, None);

    let follower_term = 2;
    let stale_leader_term = follower_term - 1;

    let membership = MockMembership::new();
    context.membership = Arc::new(membership);

    let mut state =
        FollowerState::<MockTypeConfig>::new(1, context.node_config.clone(), None, None, None);
    state.shared_state_mut().update_current_term(follower_term);

    let deadline_before = state.timer.next_deadline;

    let append_entries_request = AppendEntriesRequest {
        term: stale_leader_term,
        leader_id: 5,
        prev_log_index: 0,
        prev_log_term: 1,
        entries: vec![],
        leader_commit_index: 0,
    };
    let (resp_tx, _resp_rx) = oneshot::channel();
    let inbound_event = InboundEvent::AppendEntries(append_entries_request, vec![resp_tx]);
    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();

    assert!(
        state
            .handle_inbound_event(inbound_event, &context, internal_event_tx)
            .await
            .is_ok(),
        "handle_inbound_event should succeed"
    );

    assert_eq!(
        state.timer.next_deadline, deadline_before,
        "a rejected, stale-term AppendEntries must NOT reset the timer — otherwise a \
         stale/misbehaving leader could keep this node from ever starting its own election"
    );
}

/// Test: FollowerState handles AppendEntries failure from handler
///
/// Scenario:
/// - Follower receives AppendEntries from leader (valid term)
/// - replication_handler.handle_append_entries returns Error (e.g., log conflict, disk error)
///
/// Expected:
/// 1. Sends LeaderDiscovered event (leader is valid, even though append failed)
/// 2. No other events sent (no commit update)
/// 3. Term updated to leader's term
/// 4. Returns AppendEntriesResponse with success=false
/// 5. handle_inbound_event returns Err()
///
/// This validates correct error handling: Leader is recognized, but
/// append operation failed and must be retried.
///
/// Original: test_handle_inbound_event_case4_3
#[tokio::test]
async fn test_handle_append_entries_with_handler_error() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let (mut context, _temp_dir) = mock_raft_context_with_temp(graceful_rx, None);

    let follower_term = 1;
    let new_leader_term = follower_term + 1;

    // Mock replication handler to return error
    let mut replication_handler = MockReplicationCore::new();
    replication_handler
        .expect_handle_append_entries()
        .returning(|_, _, _| Err(Error::Fatal("test error".to_string())));

    let membership = MockMembership::new();
    context.membership = Arc::new(membership);
    context.handlers.replication_handler = replication_handler;

    let mut state =
        FollowerState::<MockTypeConfig>::new(1, context.node_config.clone(), None, None, None);
    state.shared_state_mut().update_current_term(follower_term);

    // Prepare AppendEntries request
    let append_entries_request = AppendEntriesRequest {
        term: new_leader_term,
        leader_id: 5,
        prev_log_index: 0,
        prev_log_term: 1,
        entries: vec![],
        leader_commit_index: 0,
    };
    let (resp_tx, resp_rx) = oneshot::channel();
    let inbound_event = InboundEvent::AppendEntries(append_entries_request, vec![resp_tx]);

    let (internal_event_tx, mut internal_event_rx) = mpsc::unbounded_channel();

    // Action: Handle AppendEntries event
    assert!(
        state
            .handle_inbound_event(inbound_event, &context, internal_event_tx)
            .await
            .is_err(),
        "handle_inbound_event should return error"
    );

    // Verify: LeaderDiscovered event sent (leader is valid)
    assert!(
        matches!(
            internal_event_rx.try_recv().unwrap(),
            InternalEvent::LeaderDiscovered(5, _)
        ),
        "Should send LeaderDiscovered event even on error"
    );

    // Verify: No other events
    assert!(
        internal_event_rx.try_recv().is_err(),
        "No other events should be sent"
    );

    // Verify: Term updated
    assert_eq!(
        state.current_term(),
        new_leader_term,
        "Should update term even on error"
    );

    // Verify: Response with success=false
    let response = resp_rx.await.expect("should receive response").unwrap();
    assert!(!response.is_success(), "Response should indicate failure");
}

// ============================================================================
// ClusterConfUpdate Tests
// ============================================================================

// ============================================================================
// Client Request Tests
// ============================================================================

/// Test: FollowerState redirects ClientWriteRequest to leader
///
/// Scenario:
/// - Follower receives ClientWriteRequest (write must go to leader)
/// - Follower is not the leader, but knows who is (id + address in membership)
///
/// Expected:
/// - Returns Ok(ClientResponse) with error = NotLeader
/// - `leader_hint` is populated so the caller can actually redirect, not just told "not leader"
///   with nowhere to go
/// - No state changes
///
/// This validates the core Raft rule: Only leader can process writes.
///
/// Original: test_handle_inbound_event_case5
#[tokio::test]
async fn test_handle_client_write_request_redirects_to_leader() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let (context, _temp_dir) = mock_context_with_leader_address(graceful_rx, 2, "127.0.0.1:9082");

    let mut state =
        FollowerState::<MockTypeConfig>::new(1, context.node_config.clone(), None, None, None);
    state.shared_state().set_current_leader(2);

    let (resp_tx, resp_rx) = oneshot::channel();
    let cmd = ClientCmd::propose(
        ClientWriteRequest {
            client_id: 1,
            command: Some(bytes::Bytes::from(
                WriteCommand::delete(bytes::Bytes::new()).encode_to_vec(),
            )),
        },
        resp_tx,
    );

    // Action: Handle ClientWriteRequest
    state.push_client_cmd(cmd, &context);

    // Verify: NOT_LEADER response, structured so the caller can redirect
    let result = resp_rx.await.expect("channel should not be closed");
    match result {
        Ok(ClientResponse {
            error, leader_hint, ..
        }) => {
            assert_eq!(error, ErrorCode::NotLeader);
            assert_eq!(
                leader_hint,
                Some(LeaderHint {
                    leader_id: 2,
                    address: "127.0.0.1:9082".to_string(),
                }),
                "must carry the leader's id and address so the caller can redirect"
            );
        }
        Err(status) => panic!(
            "expected Ok(ClientResponse {{ error: NotLeader, leader_hint: Some(_) }}), got bare Err(Status): {status:?}"
        ),
    }
}

// ============================================================================
// create_not_leader_response() Tests
// ============================================================================

/// Leader known and its address is in cluster membership -> hint populated.
#[tokio::test]
async fn test_create_not_leader_response_returns_hint_when_leader_address_known() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let (context, _temp_dir) = mock_context_with_leader_address(graceful_rx, 2, "127.0.0.1:9082");

    let state =
        FollowerState::<MockTypeConfig>::new(1, context.node_config.clone(), None, None, None);
    state.shared_state().set_current_leader(2);

    let response = state.create_not_leader_response(&context);

    assert_eq!(response.error, ErrorCode::NotLeader);
    assert_eq!(
        response.leader_hint,
        Some(LeaderHint {
            leader_id: 2,
            address: "127.0.0.1:9082".to_string(),
        }),
        "must return the leader's id and address so the caller can redirect"
    );
}

/// Leader id known but missing from membership (stale view) -> no hint, not a crash.
#[tokio::test]
async fn test_create_not_leader_response_returns_no_hint_when_leader_address_unknown() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    // Membership only knows about node 2 — id 99 (set as leader below) resolves to None.
    let (context, _temp_dir) = mock_context_with_leader_address(graceful_rx, 2, "127.0.0.1:9082");

    let state =
        FollowerState::<MockTypeConfig>::new(1, context.node_config.clone(), None, None, None);
    state.shared_state().set_current_leader(99); // no membership entry for id 99

    let response = state.create_not_leader_response(&context);

    assert_eq!(response.error, ErrorCode::NotLeader);
    assert_eq!(
        response.leader_hint, None,
        "must degrade to no hint, not panic, when the known leader id isn't in membership"
    );
}

/// No leader known at all (e.g. mid-election) -> no hint.
#[tokio::test]
async fn test_create_not_leader_response_returns_no_hint_when_leader_unknown() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let (context, _temp_dir) = mock_raft_context_with_temp(graceful_rx, None);

    let state =
        FollowerState::<MockTypeConfig>::new(1, context.node_config.clone(), None, None, None);
    // current_leader() defaults to None; not set here.

    let response = state.create_not_leader_response(&context);

    assert_eq!(response.error, ErrorCode::NotLeader);
    assert_eq!(response.leader_hint, None);
}

/// Test: FollowerState rejects ClientCmd::Scan with NotLeader error
///
/// Scan reads require linearizable prefix enumeration from the leader.
/// Followers must reject with Ok(ClientResponse{ error: NotLeader, .. }), same
/// as Propose/Read, so the client can redirect to the current leader.
#[tokio::test]
async fn test_scan_cmd_follower_rejects_with_not_leader() {
    use bytes::Bytes;

    let (_graceful_tx, graceful_rx) = watch::channel(());
    let (context, _temp_dir) = mock_raft_context_with_temp(graceful_rx, None);

    let mut state =
        FollowerState::<MockTypeConfig>::new(1, context.node_config.clone(), None, None, None);

    let (resp_tx, resp_rx) = oneshot::channel();
    let cmd = ClientCmd::Scan(Bytes::from("/services/"), resp_tx);

    state.push_client_cmd(cmd, &context);

    let result = resp_rx.await.expect("channel should not be closed");
    match result {
        Ok(ClientResponse { error, .. }) => {
            assert_eq!(error, ErrorCode::NotLeader);
        }
        Err(status) => panic!(
            "expected Ok(ClientResponse {{ error: NotLeader, .. }}), got bare Err(Status): {status:?}"
        ),
    }
}

/// Test: FollowerState rejects ClientReadRequest with LinearizableRead policy
///
/// Scenario:
/// - Follower receives ClientReadRequest with LinearizableRead consistency
/// - LinearizableRead requires leader involvement (lease-based or ReadIndex)
///
/// Expected:
/// - Returns response with error_code = NOT_LEADER
/// - handle_inbound_event returns Ok(())
///
/// This validates that linearizable reads must go through leader to ensure
/// consistency guarantees (leader lease or ReadIndex protocol).
///
/// Original: test_handle_inbound_event_case6_1
#[tokio::test]
async fn test_handle_client_read_request_linearizable_redirects_to_leader() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let (context, _temp_dir) = mock_raft_context_with_temp(graceful_rx, None);

    let mut state =
        FollowerState::<MockTypeConfig>::new(1, context.node_config.clone(), None, None, None);

    let client_read_request = ClientReadRequest {
        client_id: 1,
        consistency_policy: Some(ReadConsistencyPolicy::LinearizableRead),
        keys: vec![],
    };

    let (resp_tx, resp_rx) = oneshot::channel();
    let cmd = ClientCmd::Read(client_read_request, resp_tx);

    // Action: Handle ClientReadRequest
    state.push_client_cmd(cmd, &context);

    // Verify: Response with NOT_LEADER error
    let result = resp_rx.await.expect("channel should not be closed");
    match result {
        Ok(ClientResponse { error, .. }) => {
            assert_eq!(error, ErrorCode::NotLeader);
        }
        Err(status) => panic!(
            "expected Ok(ClientResponse {{ error: NotLeader, .. }}), got bare Err(Status): {status:?}"
        ),
    }
}

/// Test: FollowerState handles ClientReadRequest with EventualConsistency policy
///
/// Scenario:
/// - Follower receives ClientReadRequest with EventualConsistency policy
/// - EventualConsistency allows reading from follower (stale reads acceptable)
/// - StateMachine handler returns data successfully
///
/// Expected:
/// - Calls state_machine_handler.read_from_state_machine()
/// - Returns response with error_code = SUCCESS
/// - Returns data from state machine
/// - handle_inbound_event returns Ok(())
///
/// This validates that followers can serve eventual consistency reads,
/// improving read scalability at the cost of potentially stale data.
///
/// Original: test_handle_inbound_event_case6_2
#[tokio::test]
async fn test_handle_client_read_request_eventual_consistency_succeeds() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let (mut context, _temp_dir) = mock_raft_context_with_temp(graceful_rx, None);

    // Mock state machine to return data
    let mut state_machine_handler = MockStateMachineHandler::<MockTypeConfig>::new();
    state_machine_handler
        .expect_read_from_state_machine()
        .times(1)
        .returning(|_| Ok(vec![]));
    context.handlers.state_machine_handler = Arc::new(state_machine_handler);

    let mut state =
        FollowerState::<MockTypeConfig>::new(1, context.node_config.clone(), None, None, None);

    let client_read_request = ClientReadRequest {
        client_id: 1,
        consistency_policy: Some(ReadConsistencyPolicy::EventualConsistency),
        keys: vec![],
    };
    let (resp_tx, resp_rx) = oneshot::channel();
    let cmd = ClientCmd::Read(client_read_request, resp_tx);

    // Action: Handle ClientReadRequest
    state.push_client_cmd(cmd, &context);

    // Verify: Response with SUCCESS
    let response = resp_rx.await.unwrap().unwrap();
    assert_eq!(
        response.error,
        ErrorCode::Success,
        "EventualConsistency read should succeed on follower"
    );
}

/// Business scenario: a follower's disk fails while a client reads from it with eventual
/// consistency. The client must get an error it can act on, not an empty "key not found" answer.
#[tokio::test]
async fn test_follower_eventual_read_reports_state_machine_failure_as_error() {
    let cases: [(fn() -> Error, ErrorCode); 1] = [(
        || -> Error { crate::StorageError::DbError("disk failure".into()).into() },
        ErrorCode::StorageIoError,
    )];

    for (failure, expected) in cases {
        let (_graceful_tx, graceful_rx) = watch::channel(());
        let (mut context, _temp_dir) = mock_raft_context_with_temp(graceful_rx, None);

        let mut state_machine_handler = MockStateMachineHandler::<MockTypeConfig>::new();
        state_machine_handler
            .expect_read_from_state_machine()
            .times(1)
            .returning(move |_| Err(failure()));
        context.handlers.state_machine_handler = Arc::new(state_machine_handler);

        let mut state =
            FollowerState::<MockTypeConfig>::new(1, context.node_config.clone(), None, None, None);
        let (resp_tx, resp_rx) = oneshot::channel();
        let cmd = ClientCmd::Read(
            ClientReadRequest {
                client_id: 1,
                consistency_policy: Some(ReadConsistencyPolicy::EventualConsistency),
                keys: vec![bytes::Bytes::from_static(b"k")],
            },
            resp_tx,
        );

        state.push_client_cmd(cmd, &context);

        let response = resp_rx.await.unwrap().unwrap();
        assert_eq!(
            response.error, expected,
            "a failed read must be reported, not answered as an empty result"
        );
        assert!(response.result.is_none());
    }
}

#[tokio::test]
async fn test_handle_join_cluster_rejects_on_follower() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let (context, _temp_dir) = mock_raft_context_with_temp(graceful_rx, None);

    let mut state =
        FollowerState::<MockTypeConfig>::new(1, context.node_config.clone(), None, None, None);

    let request = JoinRequest {
        status: d_engine_proto::common::NodeStatus::Promotable as i32,
        node_id: 2,
        node_role: NodeRole::Learner.into(),
        address: "127.0.0.1:9090".to_string(),
    };
    let (resp_tx, resp_rx) = oneshot::channel();
    let inbound_event = InboundEvent::JoinCluster(request, resp_tx);
    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();

    // Action: Handle JoinCluster event
    let result = state.handle_inbound_event(inbound_event, &context, internal_event_tx).await;

    // Verify: Returns error
    assert!(
        result.is_err(),
        "Follower should reject JoinCluster request"
    );

    // Verify: Response with PermissionDenied
    let response = resp_rx.await.expect("Should receive response");
    assert!(response.is_err(), "Response should be error");
    let status = response.unwrap_err();
    assert_eq!(
        status.code(),
        Code::PermissionDenied,
        "Should return PermissionDenied"
    );
}

/// Test: Follower returns Unavailable when it has not yet learned the leader.
///
/// Scenario:
/// - Follower has no current_leader (e.g. node just started, no heartbeat received yet)
/// - Client sends DiscoverLeader
///
/// Expected:
/// - handle_inbound_event returns Ok() (not a fatal error)
/// - Response carries Status::Unavailable — tells the client to retry later
///
/// Original: test_handle_inbound_event_case11
#[tokio::test]
async fn test_discover_leader_returns_unavailable_when_leader_unknown() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let (context, _temp_dir) = mock_raft_context_with_temp(graceful_rx, None);

    let mut state =
        FollowerState::<MockTypeConfig>::new(1, context.node_config.clone(), None, None, None);
    // No set_current_leader call — follower has no leader info.

    let request = LeaderDiscoveryRequest {
        node_id: 2,
        requester_address: "127.0.0.1:9090".to_string(),
    };
    let (resp_tx, resp_rx) = oneshot::channel();
    let inbound_event = InboundEvent::DiscoverLeader(request, resp_tx);
    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();

    let result = state.handle_inbound_event(inbound_event, &context, internal_event_tx).await;

    assert!(result.is_ok(), "handle_inbound_event must not be fatal");

    let response = resp_rx.await.expect("Should receive response");
    assert!(response.is_err());
    assert_eq!(
        response.unwrap_err().code(),
        Code::Unavailable,
        "Unknown leader → Unavailable (client should retry)"
    );
}

/// Test: Follower redirects client to known leader address.
///
/// Scenario:
/// - Follower received a heartbeat from node 3 and stored it as current_leader
/// - Client sends DiscoverLeader
/// - Membership returns node 3's address
///
/// Expected:
/// - Response carries leader_id=3, leader_address, and current term
///
/// Note: The returned leader_id may be stale if the leader stepped down after the last heartbeat.
/// This is acceptable — the client will get a NotLeader error from that node and retry.
/// The term returned alongside helps the client detect staleness.
#[tokio::test]
async fn test_discover_leader_returns_known_leader_address() {
    use d_engine_proto::common::NodeRole::Leader;
    use d_engine_proto::common::NodeStatus;
    use d_engine_proto::server::cluster::NodeMeta;

    let (_graceful_tx, graceful_rx) = watch::channel(());
    let (mut context, _temp_dir) = mock_raft_context_with_temp(graceful_rx, None);

    let mut membership = MockMembership::new();
    membership
        .expect_retrieve_node_meta()
        .with(mockall::predicate::eq(3u32))
        .returning(|_| {
            Some(NodeMeta {
                id: 3,
                address: "10.0.0.3:50051".to_string(),
                role: Leader.into(),
                status: NodeStatus::Active.into(),
            })
        });
    context.membership = Arc::new(membership);

    let mut state =
        FollowerState::<MockTypeConfig>::new(1, context.node_config.clone(), None, None, None);
    state.shared_state.set_current_leader(3);
    state.shared_state_mut().update_current_term(5);

    let request = LeaderDiscoveryRequest {
        node_id: 2,
        requester_address: "127.0.0.1:9090".to_string(),
    };
    let (resp_tx, resp_rx) = oneshot::channel();
    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();

    let result = state
        .handle_inbound_event(
            InboundEvent::DiscoverLeader(request, resp_tx),
            &context,
            internal_event_tx,
        )
        .await;

    assert!(result.is_ok());
    let response = resp_rx.await.expect("Should receive response").unwrap();
    assert_eq!(response.leader_id, 3);
    assert_eq!(response.leader_address, "10.0.0.3:50051");
    assert_eq!(
        response.term, 5,
        "Response must carry current term for staleness detection"
    );
}

/// Test: Follower knows a leader ID but cannot find its metadata — returns NotFound.
///
/// Scenario:
/// - Follower has current_leader=3 but membership has no metadata for node 3 (e.g. membership
///   config not yet propagated after cluster reconfiguration)
///
/// Expected:
/// - Response carries Status::NotFound
#[tokio::test]
async fn test_discover_leader_returns_not_found_when_metadata_missing() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let (mut context, _temp_dir) = mock_raft_context_with_temp(graceful_rx, None);

    let mut membership = MockMembership::new();
    membership.expect_retrieve_node_meta().returning(|_| None);
    context.membership = Arc::new(membership);

    let mut state =
        FollowerState::<MockTypeConfig>::new(1, context.node_config.clone(), None, None, None);
    state.shared_state.set_current_leader(3);

    let request = LeaderDiscoveryRequest {
        node_id: 2,
        requester_address: "127.0.0.1:9090".to_string(),
    };
    let (resp_tx, resp_rx) = oneshot::channel();
    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();

    let result = state
        .handle_inbound_event(
            InboundEvent::DiscoverLeader(request, resp_tx),
            &context,
            internal_event_tx,
        )
        .await;

    assert!(result.is_ok());
    let response = resp_rx.await.expect("Should receive response");
    assert_eq!(
        response.unwrap_err().code(),
        Code::NotFound,
        "Known leader ID but missing metadata → NotFound"
    );
}

// ============================================================================
// Snapshot Tests Module
// ============================================================================

mod snapshot_tests {
    use std::sync::atomic::Ordering;

    use super::*;

    /// Test: Follower gracefully ignores stale leader-only internal events
    ///
    /// Protocol scenario: a leader steps down to follower while internal events
    /// (LogPurgeCompleted, PromoteReadyLearners, StepDownSelfRemoved, MembershipApplied)
    /// are still queued in internal_event_rx.  All must be silently ignored — returning an error
    /// here would trigger a non-fatal warning log and waste a loop iteration for no reason.
    ///
    /// Expected: all return Ok(()) — no panic, no state change.
    #[tokio::test]
    async fn test_follower_ignores_stale_leader_internal_events() {
        let (_graceful_tx, graceful_rx) = watch::channel(());
        let (context, _temp_dir) = mock_raft_context_with_temp(graceful_rx, None);

        let mut state =
            FollowerState::<MockTypeConfig>::new(1, context.node_config.clone(), None, None, None);
        let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();

        // LogPurgeCompleted: leader-only, but stale events after step-down must not error.
        // Must also clear scheduled_purge_upto to prevent duplicate execution.
        state.pending_purge_upto = Some(LogId { term: 1, index: 1 });
        assert!(
            state.handle_log_purge_completed(LogId { term: 1, index: 1 }).is_ok(),
            "Stale LogPurgeCompleted should be silently ignored"
        );
        assert!(
            state.pending_purge_upto.is_none(),
            "handle_log_purge_completed must clear scheduled_purge_upto"
        );

        // PromoteReadyLearners: leader-only, same reasoning
        assert!(
            state.handle_promote_ready_learners(&context, &internal_event_tx).await.is_ok(),
            "Stale PromoteReadyLearners should be silently ignored"
        );

        // StepDownSelfRemoved: only leader can self-remove, stale event must not error
        assert!(
            state.handle_self_removed(&internal_event_tx).is_ok(),
            "Stale StepDownSelfRemoved should be silently ignored"
        );

        // MembershipApplied: follower has no cache to refresh — pure no-op
        assert!(
            state.handle_membership_applied(&context, &internal_event_tx).await.is_ok(),
            "MembershipApplied on follower should be a no-op"
        );
    }

    /// Test: Follower ignores duplicate CreateSnapshot while one is already in progress
    ///
    /// The `snapshot_in_progress` flag guards against concurrent snapshot creation.
    /// A second trigger (e.g. from two rapid ApplyCompleted events) must be silently
    /// dropped rather than spawning a second background task.
    ///
    /// Expected:
    /// - First call: Ok(), sets snapshot_in_progress = true, spawns background task
    /// - Second call: Ok(), skips (flag already set), flag remains true
    #[tokio::test]
    async fn test_follower_ignores_duplicate_create_snapshot() {
        let (_graceful_tx, graceful_rx) = watch::channel(());
        let (context, _temp_dir) = mock_raft_context_with_temp(graceful_rx, None);

        let mut state =
            FollowerState::<MockTypeConfig>::new(1, context.node_config.clone(), None, None, None);
        let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();

        // First trigger — starts background snapshot
        let result1 = state.handle_create_snapshot(&context, &internal_event_tx).await;
        assert!(
            result1.is_ok(),
            "First handle_create_snapshot should succeed"
        );
        assert!(
            state.snapshot_in_progress.load(Ordering::SeqCst),
            "snapshot_in_progress should be true after first trigger"
        );

        // Second trigger while first is still running — must be a no-op
        let result2 = state.handle_create_snapshot(&context, &internal_event_tx).await;
        assert!(
            result2.is_ok(),
            "Second handle_create_snapshot should return Ok (skipped)"
        );
        assert!(
            state.snapshot_in_progress.load(Ordering::SeqCst),
            "snapshot_in_progress should remain true"
        );
    }

    /// Test: Follower resets snapshot_in_progress and updates last_purged_index on success
    ///
    /// Per Raft §7, followers independently purge logs after a successful snapshot.
    /// This test verifies both the flag lifecycle and the purge side-effect.
    ///
    /// Scenario:
    /// - snapshot_in_progress is pre-set to true (simulating an in-flight snapshot)
    /// - SnapshotCreated arrives with a successful result (last_included = index 50)
    ///
    /// Expected:
    /// - snapshot_in_progress reset to false
    /// - last_purged_index updated to Some(LogId { term: 1, index: 50 })
    #[tokio::test]
    async fn test_follower_snapshot_created_success_resets_flag_and_purges_logs() {
        let (_graceful_tx, graceful_rx) = watch::channel(());

        // retained_log_entries = 1, last_included.index = 50 → purge_upto_index = 49
        let mut raft_log = mock_raft_log();
        raft_log
            .expect_entry_term()
            .withf(|&idx| idx == 49)
            .times(1)
            .returning(|_| Some(1));
        let _temp_dir = tempfile::tempdir().unwrap();
        let mut nc = node_config(_temp_dir.path().to_str().unwrap());
        nc.raft.snapshot.retained_log_entries = 1;
        let context = MockBuilder::new(graceful_rx)
            .with_raft_log(raft_log)
            .with_node_config(nc)
            .build_context();

        let mut state =
            FollowerState::<MockTypeConfig>::new(1, context.node_config.clone(), None, None, None);

        state.snapshot_in_progress.store(true, Ordering::SeqCst);
        state.update_commit_index(100).unwrap();

        let last_included = LogId { term: 1, index: 50 };
        let metadata = d_engine_proto::server::storage::SnapshotMetadata {
            last_included: Some(last_included),
            checksum: bytes::Bytes::new(),
        };
        let snapshot_result = Ok((metadata, std::path::PathBuf::from("/tmp/snap.bin")));

        let (internal_event_tx, mut internal_event_rx) = mpsc::unbounded_channel();
        let result = state
            .handle_snapshot_created(snapshot_result, &context, &internal_event_tx)
            .await;

        assert!(result.is_ok(), "handle_snapshot_created should succeed");
        assert!(
            !state.snapshot_in_progress.load(Ordering::SeqCst),
            "snapshot_in_progress must be false after completion"
        );
        // last_purged_index is updated via LogPurgeCompleted event (processed by event loop).
        // Verify the event was dispatched with purge_upto = last_included - retained_log_entries.
        let event = internal_event_rx
            .try_recv()
            .expect("LogPurgeCompleted event must be dispatched after successful purge");
        assert!(
            matches!(
                event,
                InternalEvent::LogPurgeCompleted(LogId { index: 49, .. })
            ),
            "purge boundary must be last_included.index(50) - retained(1) = 49, got: {event:?}"
        );
    }

    /// Test: Follower resets snapshot_in_progress on failure but does NOT purge logs
    ///
    /// A failed snapshot must not advance the purge boundary — the logs are still needed.
    /// The flag must still be cleared so the next ApplyCompleted can retry.
    ///
    /// Expected:
    /// - snapshot_in_progress reset to false
    /// - last_purged_index remains None (no purge on failure)
    /// - handler returns Ok() (error is logged, not propagated)
    #[tokio::test]
    async fn test_follower_snapshot_created_failure_resets_flag_no_purge() {
        let (_graceful_tx, graceful_rx) = watch::channel(());
        let (context, _temp_dir) = mock_raft_context_with_temp(graceful_rx, None);

        let mut state =
            FollowerState::<MockTypeConfig>::new(1, context.node_config.clone(), None, None, None);
        state.snapshot_in_progress.store(true, Ordering::SeqCst);

        let snapshot_result = Err(Error::Fatal("Snapshot creation failed".to_string()));

        let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();
        let result = state
            .handle_snapshot_created(snapshot_result, &context, &internal_event_tx)
            .await;

        assert!(
            result.is_ok(),
            "handle_snapshot_created should return Ok even on failure"
        );
        assert!(
            !state.snapshot_in_progress.load(Ordering::SeqCst),
            "snapshot_in_progress must be cleared even after failure"
        );
        assert_eq!(
            state.last_purged_index, None,
            "last_purged_index must not advance when snapshot failed"
        );
    }

    /// Test: Complete snapshot lifecycle — create, complete, create again
    ///
    /// Validates the full flag cycle: false → true (create) → false (created ok) → true (create
    /// again). Ensures the follower can take multiple snapshots over its lifetime without
    /// getting stuck.
    #[tokio::test]
    async fn test_follower_snapshot_lifecycle() {
        let (_graceful_tx, graceful_rx) = watch::channel(());
        let mut raft_log = mock_raft_log();
        raft_log.expect_entry_term().times(1).returning(|_| Some(1));
        let _temp_dir = tempfile::tempdir().unwrap();
        let mut nc = node_config(_temp_dir.path().to_str().unwrap());
        nc.raft.snapshot.retained_log_entries = 1;
        let context = MockBuilder::new(graceful_rx)
            .with_raft_log(raft_log)
            .with_node_config(nc)
            .build_context();

        let mut state =
            FollowerState::<MockTypeConfig>::new(1, context.node_config.clone(), None, None, None);
        let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();

        // Phase 1: trigger snapshot
        assert!(state.handle_create_snapshot(&context, &internal_event_tx).await.is_ok());
        assert!(
            state.snapshot_in_progress.load(Ordering::SeqCst),
            "flag set after create"
        );

        // Phase 2: snapshot completes successfully
        let metadata = d_engine_proto::server::storage::SnapshotMetadata {
            last_included: Some(LogId {
                term: 1,
                index: 100,
            }),
            checksum: bytes::Bytes::new(),
        };
        let ok_result = Ok((metadata, std::path::PathBuf::from("/tmp/snap1.bin")));
        assert!(
            state
                .handle_snapshot_created(ok_result, &context, &internal_event_tx)
                .await
                .is_ok()
        );
        assert!(
            !state.snapshot_in_progress.load(Ordering::SeqCst),
            "flag cleared after created"
        );

        // Phase 3: second snapshot can now be triggered
        assert!(state.handle_create_snapshot(&context, &internal_event_tx).await.is_ok());
        assert!(
            state.snapshot_in_progress.load(Ordering::SeqCst),
            "flag set again for second snapshot"
        );
    }
}

// ============================================================================
// ClientRead Consistency Policy Tests Module
// ============================================================================

mod handle_client_read_request {
    use super::*;
    use crate::RaftNodeConfig;
    use crate::config::ReadConsistencyPolicy as ServerPolicy;
    use crate::config::ReadConsistencyPolicy as ClientPolicy;
    use crate::convert::safe_kv_bytes;

    /// Test: Follower rejects LeaseRead policy
    ///
    /// Scenario:
    /// - Client requests read with LeaseRead consistency policy
    /// - LeaseRead requires leader lease for linearizability
    ///
    /// Expected:
    /// - Returns response with error_code = NOT_LEADER
    /// - handle_inbound_event returns Ok()
    ///
    /// This validates that follower correctly rejects lease-based reads
    /// which require leader involvement.
    ///
    /// Original: test_handle_client_read_lease_read_policy (in module)
    #[tokio::test]
    async fn test_follower_rejects_lease_read_policy() {
        let (_graceful_tx, graceful_rx) = watch::channel(());

        let mut node_config = RaftNodeConfig::default();
        node_config.raft.read_consistency.allow_client_override = true;
        let context = MockBuilder::new(graceful_rx).with_node_config(node_config).build_context();

        let mut state =
            FollowerState::<MockTypeConfig>::new(1, context.node_config.clone(), None, None, None);

        let client_read_request = ClientReadRequest {
            client_id: 1,
            consistency_policy: Some(ClientPolicy::LeaseRead),
            keys: vec![safe_kv_bytes(1)],
        };

        let (resp_tx, resp_rx) = oneshot::channel();
        let cmd = ClientCmd::Read(client_read_request, resp_tx);

        state.push_client_cmd(cmd, &context);

        let result = resp_rx.await.expect("channel should not be closed");
        match result {
            Ok(ClientResponse { error, .. }) => {
                assert_eq!(
                    error,
                    ErrorCode::NotLeader,
                    "LeaseRead should be rejected by follower"
                );
            }
            Err(status) => panic!(
                "expected Ok(ClientResponse {{ error: NotLeader, .. }}), got bare Err(Status): {status:?}"
            ),
        }
    }

    /// Test: Follower uses server default policy (LinearizableRead)
    ///
    /// Scenario:
    /// - Client sends read request without specifying consistency policy
    /// - Server default is LinearizableRead
    /// - Follower cannot serve linearizable reads
    ///
    /// Expected:
    /// - Returns response with error_code = NOT_LEADER
    /// - handle_inbound_event returns Ok()
    ///
    /// This validates that follower respects server default policy
    /// and redirects when it cannot satisfy the consistency requirement.
    ///
    /// Original: test_handle_client_read_unspecified_policy (in module)
    #[tokio::test]
    async fn test_follower_applies_server_default_policy() {
        let (_graceful_tx, graceful_rx) = watch::channel(());

        // Server default is LinearizableRead, should be rejected by follower
        let mut node_config = RaftNodeConfig::default();
        node_config.raft.read_consistency.default_policy = ServerPolicy::LinearizableRead;

        let context = MockBuilder::new(graceful_rx).with_node_config(node_config).build_context();

        let mut state =
            FollowerState::<MockTypeConfig>::new(1, context.node_config.clone(), None, None, None);

        let client_read_request = ClientReadRequest {
            client_id: 1,
            consistency_policy: None, // Use server default
            keys: vec![safe_kv_bytes(1)],
        };

        let (resp_tx, resp_rx) = oneshot::channel();
        let cmd = ClientCmd::Read(client_read_request, resp_tx);

        state.push_client_cmd(cmd, &context);

        let result = resp_rx.await.expect("channel should not be closed");
        match result {
            Ok(ClientResponse { error, .. }) => {
                assert_eq!(
                    error,
                    ErrorCode::NotLeader,
                    "Default LinearizableRead should be rejected by follower"
                );
            }
            Err(status) => panic!(
                "expected Ok(ClientResponse {{ error: NotLeader, .. }}), got bare Err(Status): {status:?}"
            ),
        }
    }

    /// Test: Follower serves EventualConsistency reads
    ///
    /// Scenario:
    /// - Server default policy is EventualConsistency
    /// - Client sends read request (uses server default)
    /// - Follower can serve eventual consistency reads
    ///
    /// Expected:
    /// - Returns response with error_code = SUCCESS
    /// - Data served from follower's state machine
    /// - handle_inbound_event returns Ok()
    ///
    /// This validates that followers can serve stale reads when
    /// eventual consistency is acceptable, improving read scalability.
    ///
    /// Original: test_handle_client_read_eventual_consistency_policy (in module)
    #[tokio::test]
    async fn test_follower_serves_eventual_consistency_reads() {
        let (_graceful_tx, graceful_rx) = watch::channel(());

        // Configure server to allow eventual consistency reads
        let mut node_config = RaftNodeConfig::default();
        node_config.raft.read_consistency.default_policy = ServerPolicy::EventualConsistency;

        let context = MockBuilder::new(graceful_rx).with_node_config(node_config).build_context();

        let mut state =
            FollowerState::<MockTypeConfig>::new(1, context.node_config.clone(), None, None, None);

        let client_read_request = ClientReadRequest {
            client_id: 1,
            consistency_policy: None, // Use server default (EventualConsistency)
            keys: vec![safe_kv_bytes(1)],
        };

        let (resp_tx, resp_rx) = oneshot::channel();
        let cmd = ClientCmd::Read(client_read_request, resp_tx);

        state.push_client_cmd(cmd, &context);

        let response = resp_rx.await.unwrap().unwrap();
        assert_eq!(
            response.error,
            ErrorCode::Success,
            "EventualConsistency read should succeed on follower"
        );
    }

    /// Test: Follower ignores client-specified LinearizableRead when override is disabled,
    /// falls back to server default EventualConsistency, and serves the read locally.
    ///
    /// Scenario:
    /// - Server default policy = EventualConsistency
    /// - allow_client_override = false (server enforces its own policy)
    /// - Client explicitly specifies LinearizableRead (should be ignored)
    ///
    /// Expected:
    /// - Follower falls back to server default (EventualConsistency)
    /// - Read is served locally from state machine
    /// - Returns response with error_code = SUCCESS
    ///
    /// This validates that when allow_client_override=false, the server default
    /// always wins regardless of what the client requests. A client requesting
    /// stronger consistency than the server default is silently downgraded.
    #[tokio::test]
    async fn test_follower_client_override_disabled_falls_back_to_server_eventual() {
        let (_graceful_tx, graceful_rx) = watch::channel(());

        // Server enforces EventualConsistency; client override is forbidden
        let mut node_config = RaftNodeConfig::default();
        node_config.raft.read_consistency.default_policy = ServerPolicy::EventualConsistency;
        node_config.raft.read_consistency.allow_client_override = false;

        let context = MockBuilder::new(graceful_rx).with_node_config(node_config).build_context();

        let mut state =
            FollowerState::<MockTypeConfig>::new(1, context.node_config.clone(), None, None, None);

        // Client requests LinearizableRead but server will ignore it
        let client_read_request = ClientReadRequest {
            client_id: 1,
            consistency_policy: Some(ClientPolicy::LinearizableRead),
            keys: vec![safe_kv_bytes(1)],
        };

        let (resp_tx, resp_rx) = oneshot::channel();
        let cmd = ClientCmd::Read(client_read_request, resp_tx);

        state.push_client_cmd(cmd, &context);

        // Follower must serve successfully using server default (EventualConsistency)
        let response = resp_rx.await.unwrap().unwrap();
        assert_eq!(
            response.error,
            ErrorCode::Success,
            "Follower should serve read using server default EventualConsistency, ignoring client LinearizableRead"
        );
    }

    /// Test: Follower ignores client-specified EventualConsistency when override is disabled,
    /// falls back to server default LinearizableRead, and rejects the request (not a leader).
    ///
    /// Scenario:
    /// - Server default policy = LinearizableRead
    /// - allow_client_override = false (server enforces its own policy)
    /// - Client explicitly specifies EventualConsistency (should be ignored)
    ///
    /// Expected:
    /// - Follower falls back to server default (LinearizableRead)
    /// - LinearizableRead requires leader — follower rejects with NOT_LEADER
    /// - Returns FailedPrecondition status
    ///
    /// This validates that allow_client_override=false prevents clients from
    /// downgrading consistency requirements (a potential security/correctness concern).
    /// The server must enforce its minimum consistency guarantee.
    #[tokio::test]
    async fn test_follower_client_override_disabled_falls_back_to_server_linear_rejects() {
        let (_graceful_tx, graceful_rx) = watch::channel(());

        // Server enforces LinearizableRead; client override is forbidden
        let mut node_config = RaftNodeConfig::default();
        node_config.raft.read_consistency.default_policy = ServerPolicy::LinearizableRead;
        node_config.raft.read_consistency.allow_client_override = false;

        let context = MockBuilder::new(graceful_rx).with_node_config(node_config).build_context();

        let mut state =
            FollowerState::<MockTypeConfig>::new(1, context.node_config.clone(), None, None, None);

        // Client requests EventualConsistency but server will ignore it
        let client_read_request = ClientReadRequest {
            client_id: 1,
            consistency_policy: Some(ClientPolicy::EventualConsistency),
            keys: vec![safe_kv_bytes(1)],
        };

        let (resp_tx, resp_rx) = oneshot::channel();
        let cmd = ClientCmd::Read(client_read_request, resp_tx);

        state.push_client_cmd(cmd, &context);

        // Follower must reject: server default is LinearizableRead which requires leader
        let result = resp_rx.await.expect("channel should not be closed");
        match result {
            Ok(ClientResponse { error, .. }) => {
                assert_eq!(
                    error,
                    ErrorCode::NotLeader,
                    "Follower must reject LinearizableRead (requires leader)"
                );
            }
            Err(status) => panic!(
                "expected Ok(ClientResponse {{ error: NotLeader, .. }}), got bare Err(Status): {status:?}"
            ),
        }
    }
}

/// Test: Follower handles FatalError and returns error
///
/// Verifies that when Follower receives FatalError from any component,
/// it returns Error::Fatal and stops further processing.
///
/// # Test Scenario
/// Follower receives FatalError event from state machine while in follower role.
/// Follower should recognize the fatal error and return Error::Fatal.
///
/// # Given
/// - Follower in normal state
/// - FatalError event from StateMachine component
///
/// # When
/// - Follower handles FatalError event via handle_inbound_event()
///
/// # Then
/// - handle_inbound_event() returns Error::Fatal
/// - Error message contains source and error details
/// - No role transition events are sent
#[tokio::test]
async fn test_follower_handles_fatal_error_returns_error() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let context = mock_raft_context(
        "/tmp/test_follower_handles_fatal_error_returns_error",
        graceful_rx,
        None,
    );

    let hard_state = context.storage.raft_log.load_hard_state().expect("Failed to load hard state");
    let mut follower = FollowerState::<MockTypeConfig>::new(
        1,
        context.node_config.clone(),
        hard_state,
        Some(0),
        None,
    );

    // Create FatalError event
    let fatal_error = InboundEvent::FatalError {
        source: "StateMachine".to_string(),
        error: "Disk failure".to_string(),
    };

    // Create internal event channel
    let (internal_event_tx, mut internal_event_rx) = mpsc::unbounded_channel::<InternalEvent>();

    // Handle the FatalError event
    let result = follower.handle_inbound_event(fatal_error, &context, internal_event_tx).await;

    // VERIFY 1: handle_inbound_event() returns Error::Fatal
    assert!(
        result.is_err(),
        "Expected handle_inbound_event to return Err, got: {result:?}"
    );

    // VERIFY 2: Error is Fatal and contains source information
    match result.unwrap_err() {
        Error::Fatal(msg) => {
            assert!(
                msg.contains("StateMachine"),
                "Error message should mention source, got: {msg}"
            );
        }
        other => panic!("Expected Error::Fatal, got: {other:?}"),
    }

    // VERIFY 3: No internal events sent
    assert!(
        internal_event_rx.try_recv().is_err(),
        "No role transition events should be sent during FatalError handling"
    );
}

/// Test: Follower ApplyCompleted triggers snapshot when condition is met
///
/// Purpose: Verify that followers independently create snapshots per Raft §7.
/// This ensures follower snapshot progress allows leader to advance its purge_safe_index
/// and prevent unbounded log growth.
///
/// Scenario:
/// - Follower receives ApplyCompleted event after state machine apply
/// - Snapshot is enabled in config
/// - State machine handler indicates snapshot should be taken
///
/// Expected:
/// - InternalEvent::CreateSnapshotEvent is sent directly on internal_event_tx (P2 unbounded)
/// - No ReprocessEvent wrapper — direct send eliminates the bounded event_tx deadlock path
#[tokio::test]
async fn test_apply_completed_triggers_snapshot_when_condition_met() {
    let (_graceful_tx, graceful_rx) = watch::channel(());

    // Create a mock state machine handler that returns true for should_snapshot
    let mut mock_sm_handler = crate::MockStateMachineHandler::new();
    mock_sm_handler
        .expect_should_snapshot()
        .with(eq(NewCommitData {
            new_commit_index: 100,
            role: NodeRole::Follower as i32,
            current_term: 1,
        }))
        .times(1)
        .returning(|_| true);

    // Build context with mock state machine handler before context creation
    let context = MockBuilder::new(graceful_rx)
        .with_state_machine_handler(mock_sm_handler)
        .build_context();

    let hard_state = context.storage.raft_log.load_hard_state().expect("Failed to load hard state");
    let mut follower = FollowerState::<MockTypeConfig>::new(
        1,
        context.node_config.clone(),
        hard_state,
        Some(0),
        None,
    );

    let (internal_event_tx, mut internal_event_rx) = mpsc::unbounded_channel::<InternalEvent>();

    // ACTION: Handle ApplyCompleted event
    let result = follower.handle_apply_completed(100, vec![], &context, &internal_event_tx).await;

    // VERIFY 1: Event handling succeeds
    assert!(
        result.is_ok(),
        "ApplyCompleted should be handled successfully, got: {result:?}"
    );

    // VERIFY 2: CreateSnapshotEvent is sent directly on internal_event_tx (P2 unbounded)
    // check_and_trigger_snapshot no longer wraps in ReprocessEvent — direct send avoids
    // the extra round-trip through event_tx that caused the original deadlock risk.
    let event = internal_event_rx.try_recv().expect("Should receive snapshot trigger event");
    assert!(
        matches!(event, InternalEvent::CreateSnapshotEvent),
        "Expected InternalEvent::CreateSnapshotEvent, got: {event:?}"
    );

    // VERIFY 3: No additional events queued
    assert!(
        internal_event_rx.try_recv().is_err(),
        "Should only send one snapshot event"
    );
}

/// Test: Follower ApplyCompleted does NOT trigger snapshot when condition is not met
///
/// Purpose: Verify that followers respect snapshot conditions and don't create unnecessary
/// snapshots.
///
/// Scenario:
/// - Follower receives ApplyCompleted event
/// - Snapshot is enabled in config
/// - State machine handler indicates snapshot should NOT be taken (returns false)
///
/// Expected:
/// - No CreateSnapshotEvent is sent
/// - ApplyCompleted is processed normally without side effects
#[tokio::test]
async fn test_apply_completed_does_not_trigger_snapshot_when_condition_not_met() {
    let (_graceful_tx, graceful_rx) = watch::channel(());

    // Create a mock state machine handler that returns false for should_snapshot
    let mut mock_sm_handler = crate::MockStateMachineHandler::new();
    mock_sm_handler
        .expect_should_snapshot()
        .with(eq(NewCommitData {
            new_commit_index: 50,
            role: NodeRole::Follower as i32,
            current_term: 1,
        }))
        .times(1)
        .returning(|_| false);

    // Build context with mock state machine handler before context creation
    let context = MockBuilder::new(graceful_rx)
        .with_state_machine_handler(mock_sm_handler)
        .build_context();

    let hard_state = context.storage.raft_log.load_hard_state().expect("Failed to load hard state");
    let mut follower = FollowerState::<MockTypeConfig>::new(
        1,
        context.node_config.clone(),
        hard_state,
        Some(0),
        None,
    );

    let (internal_event_tx, mut internal_event_rx) = mpsc::unbounded_channel::<InternalEvent>();

    // ACTION: Handle ApplyCompleted event
    let result = follower.handle_apply_completed(50, vec![], &context, &internal_event_tx).await;

    // VERIFY 1: Event handling succeeds
    assert!(
        result.is_ok(),
        "ApplyCompleted should be handled successfully"
    );

    // VERIFY 2: No snapshot event is sent
    assert!(
        internal_event_rx.try_recv().is_err(),
        "Should not send snapshot event when condition is not met"
    );
}

/// Test: Follower ApplyCompleted respects snapshot config disabled state
///
/// Purpose: Verify that snapshots are not triggered when snapshot feature is disabled.
///
/// Scenario:
/// - Follower receives ApplyCompleted event
/// - Snapshot is DISABLED in config (enable = false)
/// - State machine handler would indicate snapshot (returns true)
///
/// Expected:
/// - No CreateSnapshotEvent is sent (config takes precedence)
/// - ApplyCompleted is processed without attempting snapshot
#[tokio::test]
async fn test_apply_completed_respects_snapshot_disabled_config() {
    let (_graceful_tx, graceful_rx) = watch::channel(());

    // Create a mock state machine handler
    let mock_sm_handler = crate::MockStateMachineHandler::new();

    // Build context with snapshot disabled and mock handler
    let mut node_config = node_config("/tmp/test_follower_snapshot_disabled");
    node_config.raft.snapshot.enable = false;

    let context = MockBuilder::new(graceful_rx)
        .with_state_machine_handler(mock_sm_handler)
        .with_node_config(node_config)
        .build_context();

    let hard_state = context.storage.raft_log.load_hard_state().expect("Failed to load hard state");
    let mut follower = FollowerState::<MockTypeConfig>::new(
        1,
        context.node_config.clone(),
        hard_state,
        Some(0),
        None,
    );

    let (internal_event_tx, mut internal_event_rx) = mpsc::unbounded_channel::<InternalEvent>();

    // ACTION: Handle ApplyCompleted event
    let result = follower.handle_apply_completed(100, vec![], &context, &internal_event_tx).await;

    // VERIFY 1: Event handling succeeds
    assert!(
        result.is_ok(),
        "ApplyCompleted should be handled successfully"
    );

    // VERIFY 2: No snapshot event is sent (snapshot disabled in config)
    assert!(
        internal_event_rx.try_recv().is_err(),
        "Should not send snapshot event when snapshot is disabled in config"
    );
}

// ============================================================================
// Role-Specific Behavior Tests
// ============================================================================

/// Follower - Lease/Linear Read Rejection
///
/// **Objective**: Verify Follower correctly rejects strong consistency reads
/// (Lease and Linearizable) with NOT_LEADER error
///
/// **Scenario**:
/// - Follower node receives Lease read request
/// - Follower node receives Linearizable read request
///
/// **Expected**:
/// - Both requests immediately rejected in push_client_cmd()
/// - Error: NOT_LEADER with Leader information
/// - No buffer entry
/// - Response time < 1ms (immediate rejection)
#[tokio::test]
async fn test_follower_rejects_strong_consistency_reads() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let (context, _temp_dir) = mock_raft_context_with_temp(graceful_rx, None);

    let mut state =
        FollowerState::<MockTypeConfig>::new(1, context.node_config.clone(), None, None, None);

    // Test 1: Lease read should be rejected
    {
        let (response_tx, response_rx) = oneshot::channel();
        let read_req = ClientReadRequest {
            client_id: 1,
            keys: vec![bytes::Bytes::from("lease_key")],
            consistency_policy: Some(ReadConsistencyPolicy::LeaseRead),
        };

        let start = tokio::time::Instant::now();

        state.push_client_cmd(ClientCmd::Read(read_req, response_tx), &context);

        let result = response_rx.await;
        let elapsed = start.elapsed();

        assert!(result.is_ok(), "Should receive response from Follower");

        // Verify: Response time < 10ms (immediate rejection)
        assert!(
            elapsed.as_millis() < 10,
            "Lease read rejection should be immediate, took {:?}ms",
            elapsed.as_millis()
        );

        // Verify: Response is NOT_LEADER error
        if let Ok(Ok(ClientResponse { error, .. })) = result {
            assert_eq!(
                error,
                ErrorCode::NotLeader,
                "Expected NOT_LEADER error for Lease read"
            );
        } else {
            panic!("Lease read to Follower should return NOT_LEADER error, got: {result:?}");
        }
    }

    // Test 2: Linearizable read should be rejected
    {
        let (response_tx, response_rx) = oneshot::channel();
        let read_req = ClientReadRequest {
            client_id: 1,
            keys: vec![bytes::Bytes::from("linear_key")],
            consistency_policy: Some(ReadConsistencyPolicy::LinearizableRead),
        };

        let start = tokio::time::Instant::now();

        state.push_client_cmd(ClientCmd::Read(read_req, response_tx), &context);

        let result = response_rx.await;
        let elapsed = start.elapsed();

        assert!(result.is_ok(), "Should receive response from Follower");

        // Verify: Response time < 1ms (immediate rejection)
        assert!(
            elapsed.as_millis() < 10,
            "Linear read rejection should be immediate, took {:?}ms",
            elapsed.as_millis()
        );

        // Verify: Response is NOT_LEADER error
        if let Ok(Ok(ClientResponse { error, .. })) = result {
            assert_eq!(
                error,
                ErrorCode::NotLeader,
                "Expected NOT_LEADER error for Linear read"
            );
        } else {
            panic!("Linear read to Follower should return NOT_LEADER error, got: {result:?}");
        }
    }
}

// ============================================================================
// Withheld-ACK tests (RPO=0, #446)
//
// End-to-end coverage of the AppendEntries workflow deciding to withhold or send.
// The queue mechanics (release / reject / carry across a role transition) are
// unit-tested in `pending_ack_test.rs`.
// ============================================================================

/// The workflow withholds a success ACK while durable_index is behind the claimed
/// index, and releases it once `handle_log_flushed` reports that index durable.
#[tokio::test]
async fn test_follower_withholds_ack_until_durable() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let (mut context, _temp_dir) = mock_raft_context_with_temp(graceful_rx, None);

    let leader_term = 2u64;
    let appended_index = 5u64;

    let mut replication_handler = MockReplicationCore::new();
    replication_handler.expect_handle_append_entries().returning(move |_, _, _| {
        Ok(AppendResponseWithUpdates {
            response: AppendEntriesResponse::success(
                1,
                leader_term,
                Some(LogId {
                    term: leader_term,
                    index: appended_index,
                }),
            ),
            commit_index_update: None,
        })
    });
    context.handlers.replication_handler = replication_handler;
    context.membership = Arc::new(MockMembership::new());

    let mut state =
        FollowerState::<MockTypeConfig>::new(1, context.node_config.clone(), None, None, None);
    state.shared_state_mut().update_current_term(leader_term);

    let append_request = AppendEntriesRequest {
        term: leader_term,
        leader_id: 2,
        prev_log_index: 0,
        prev_log_term: 0,
        entries: vec![],
        leader_commit_index: 0,
    };
    let (resp_tx, mut resp_rx) = oneshot::channel();
    let inbound_event = InboundEvent::AppendEntries(append_request, vec![resp_tx]);
    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();

    assert!(
        state
            .handle_inbound_event(inbound_event, &context, internal_event_tx)
            .await
            .is_ok()
    );

    // RPO=0: the ACK is withheld while durable_index < claimed index (5).
    assert!(
        resp_rx.try_recv().is_err(),
        "ACK must be withheld until durable_index catches up"
    );

    // Simulate LogFlushed: durable_index advances to 5, releasing the withheld ACK.
    let (flush_tx, _flush_rx) = mpsc::unbounded_channel();
    state.handle_log_flushed(appended_index, &context, &flush_tx).await;

    let response = resp_rx.try_recv().expect("ACK must be released once durable").unwrap();
    assert!(response.is_success());
}

/// #446: two independent AppendEntries requests (e.g. a leader retry) that both claim
/// the same threshold index must both eventually receive a response — the second one
/// landing on `pending_append_acks` must not silently overwrite the first.
#[tokio::test]
async fn test_multiple_requests_at_same_threshold_all_receive_response() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let (mut context, _temp_dir) = mock_raft_context_with_temp(graceful_rx, None);

    let leader_term = 2u64;
    let claimed_index = 5u64;

    let mut replication_handler = MockReplicationCore::new();
    replication_handler
        .expect_handle_append_entries()
        .times(2)
        .returning(move |_, _, _| {
            Ok(AppendResponseWithUpdates {
                response: AppendEntriesResponse::success(
                    1,
                    leader_term,
                    Some(LogId {
                        term: leader_term,
                        index: claimed_index,
                    }),
                ),
                commit_index_update: None,
            })
        });
    context.handlers.replication_handler = replication_handler;
    context.membership = Arc::new(MockMembership::new());

    let mut state =
        FollowerState::<MockTypeConfig>::new(1, context.node_config.clone(), None, None, None);
    state.shared_state_mut().update_current_term(leader_term);

    let append_request = AppendEntriesRequest {
        term: leader_term,
        leader_id: 2,
        prev_log_index: 0,
        prev_log_term: 0,
        entries: vec![],
        leader_commit_index: 0,
    };
    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();

    // First request lands on threshold=5 and gets withheld.
    let (resp_tx1, mut resp_rx1) = oneshot::channel();
    state
        .handle_inbound_event(
            InboundEvent::AppendEntries(append_request.clone(), vec![resp_tx1]),
            &context,
            internal_event_tx.clone(),
        )
        .await
        .unwrap();

    // A second, independent request (e.g. leader retry) also claims index 5.
    let (resp_tx2, mut resp_rx2) = oneshot::channel();
    state
        .handle_inbound_event(
            InboundEvent::AppendEntries(append_request, vec![resp_tx2]),
            &context,
            internal_event_tx,
        )
        .await
        .unwrap();

    assert!(
        resp_rx1.try_recv().is_err(),
        "first request must still be withheld"
    );
    assert!(
        resp_rx2.try_recv().is_err(),
        "second request must still be withheld"
    );

    let (flush_tx, _flush_rx) = mpsc::unbounded_channel();
    state.handle_log_flushed(claimed_index, &context, &flush_tx).await;

    // Both senders — not just one — must receive a response. A single-value
    // `BTreeMap<u64, PendingAck>` without `.entry().or_insert_with(...)` merging would
    // let the second insert silently overwrite the first, dropping this ACK forever.
    let response1 = resp_rx1.try_recv().expect("first sender must receive a response").unwrap();
    let response2 = resp_rx2
        .try_recv()
        .expect("second sender must also receive a response, not be silently overwritten")
        .unwrap();
    assert!(response1.is_success());
    assert!(response2.is_success());
}

/// #446: a request from a newer term that claims an index already withheld under an
/// older term must be answered on its own merits — not inherit the stale entry's
/// conflict.
///
/// term 2: request A claims index 5, withheld.
/// term 3: a new leader's request B claims the same index 5, withheld.
/// index 5 becomes durable: A (term 2, now stale) gets a conflict; B (term 3) gets success.
#[tokio::test]
async fn test_newer_term_request_on_same_index_is_not_failed_by_stale_pending_ack() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let (mut context, _temp_dir) = mock_raft_context_with_temp(graceful_rx, None);

    let claimed_index = 5u64;
    let calls = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let calls_in_mock = calls.clone();

    let mut replication_handler = MockReplicationCore::new();
    replication_handler
        .expect_handle_append_entries()
        .times(2)
        .returning(move |_, _, _| {
            let term = if calls_in_mock.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
                2
            } else {
                3
            };
            Ok(AppendResponseWithUpdates {
                response: AppendEntriesResponse::success(
                    1,
                    term,
                    Some(LogId {
                        term,
                        index: claimed_index,
                    }),
                ),
                commit_index_update: None,
            })
        });
    context.handlers.replication_handler = replication_handler;
    context.membership = Arc::new(MockMembership::new());

    let mut state =
        FollowerState::<MockTypeConfig>::new(1, context.node_config.clone(), None, None, None);
    state.shared_state_mut().update_current_term(2);

    let request = |term: u64| AppendEntriesRequest {
        term,
        leader_id: 2,
        prev_log_index: 0,
        prev_log_term: 0,
        entries: vec![],
        leader_commit_index: 0,
    };
    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();

    let (tx_old, mut rx_old) = oneshot::channel();
    state
        .handle_inbound_event(
            InboundEvent::AppendEntries(request(2), vec![tx_old]),
            &context,
            internal_event_tx.clone(),
        )
        .await
        .unwrap();

    // A new leader takes over at term 3 before index 5 is durable. The term bump
    // must come from the request itself (via `commit_hard_state`), as in production.
    let (tx_new, mut rx_new) = oneshot::channel();
    state
        .handle_inbound_event(
            InboundEvent::AppendEntries(request(3), vec![tx_new]),
            &context,
            internal_event_tx,
        )
        .await
        .unwrap();

    let (flush_tx, _flush_rx) = mpsc::unbounded_channel();
    state.handle_log_flushed(claimed_index, &context, &flush_tx).await;

    let old = rx_old.try_recv().expect("term-2 request must be answered").unwrap();
    assert!(
        !old.is_success(),
        "term-2 ACK was withheld under a term this node has left — must be a conflict"
    );
    let new = rx_new.try_recv().expect("term-3 request must be answered").unwrap();
    assert!(
        new.is_success(),
        "term-3 request claims a durable index under the current term — it must not \
         be failed by the stale term-2 entry on the same index"
    );
}

/// Follower sends ACK immediately for heartbeat (no entries).
#[tokio::test]
async fn test_follower_acks_immediately_for_heartbeat() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let (mut context, _temp_dir) = mock_raft_context_with_temp(graceful_rx, None);

    let leader_term = 2u64;

    let mut replication_handler = MockReplicationCore::new();
    replication_handler.expect_handle_append_entries().returning(move |_, _, _| {
        Ok(AppendResponseWithUpdates {
            response: AppendEntriesResponse::success(1, leader_term, None),
            commit_index_update: None,
        })
    });
    context.handlers.replication_handler = replication_handler;
    context.membership = Arc::new(MockMembership::new());

    let mut state =
        FollowerState::<MockTypeConfig>::new(1, context.node_config.clone(), None, None, None);
    state.shared_state_mut().update_current_term(leader_term);

    let append_request = AppendEntriesRequest {
        term: leader_term,
        leader_id: 2,
        prev_log_index: 0,
        prev_log_term: 0,
        entries: vec![],
        leader_commit_index: 0,
    };
    let (resp_tx, mut resp_rx) = oneshot::channel();
    let inbound_event = InboundEvent::AppendEntries(append_request, vec![resp_tx]);
    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();

    assert!(
        state
            .handle_inbound_event(inbound_event, &context, internal_event_tx)
            .await
            .is_ok()
    );

    let response = resp_rx.try_recv().expect("Heartbeat ACK must be sent immediately");
    assert!(response.unwrap().is_success());
}

/// commit_index advances immediately on AppendEntries, ACK is also sent immediately.
#[tokio::test]
async fn test_follower_commit_index_and_ack_both_sent_immediately() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let (mut context, _temp_dir) = mock_raft_context_with_temp(graceful_rx, None);

    let leader_term = 2u64;
    let appended_index = 5u64;
    let new_commit = 3u64;

    let mut replication_handler = MockReplicationCore::new();
    replication_handler.expect_handle_append_entries().returning(move |_, _, _| {
        Ok(AppendResponseWithUpdates {
            response: AppendEntriesResponse::success(
                1,
                leader_term,
                Some(LogId {
                    term: leader_term,
                    index: appended_index,
                }),
            ),
            commit_index_update: Some(new_commit),
        })
    });
    context.handlers.replication_handler = replication_handler;
    context.membership = Arc::new(MockMembership::new());

    let mut state =
        FollowerState::<MockTypeConfig>::new(1, context.node_config.clone(), None, None, None);
    state.shared_state_mut().update_current_term(leader_term);

    let append_request = AppendEntriesRequest {
        term: leader_term,
        leader_id: 2,
        prev_log_index: 0,
        prev_log_term: 0,
        entries: vec![],
        leader_commit_index: new_commit,
    };
    let (resp_tx, mut resp_rx) = oneshot::channel();
    let inbound_event = InboundEvent::AppendEntries(append_request, vec![resp_tx]);
    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();

    assert!(
        state
            .handle_inbound_event(inbound_event, &context, internal_event_tx)
            .await
            .is_ok()
    );

    assert_eq!(
        state.commit_index(),
        new_commit,
        "commit_index must advance immediately"
    );
    // RPO=0: commit_index advances immediately, but the ACK is withheld until durable.
    assert!(
        resp_rx.try_recv().is_err(),
        "ACK must be withheld until durable_index catches up"
    );

    // Simulate LogFlushed: durable_index advances to 5, releasing the withheld ACK.
    let (flush_tx, _flush_rx) = mpsc::unbounded_channel();
    state.handle_log_flushed(appended_index, &context, &flush_tx).await;

    let response = resp_rx.try_recv().expect("ACK must be released once durable").unwrap();
    assert!(response.is_success());
}

/// Spawns a fake Worker that answers exactly one `InstallSnapshot` command with `result`,
/// then exits. Returns a `StateMachineCommandSender` wired to it — stands in for the real
/// `StateMachineWorker`, which isn't running in these role-layer unit tests.
fn fake_command_sink_install_snapshot(
    result: crate::Result<SnapshotApplyResult>
) -> StateMachineCommandSender {
    let (tx, mut rx) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        if let Some(StateMachineCommand::InstallSnapshot { response, .. }) = rx.recv().await {
            let _ = response.send(result);
        }
    });
    StateMachineCommandSender::new(tx)
}

// ============================================================================
// InstallSnapshotChunk Tests
// ============================================================================

/// Follower reports success when snapshot is fully transferred and applied.
///
/// # Given
/// - prepare_snapshot_stream returns Ok(())
///
/// # When
/// - Leader pushes a snapshot (InstallSnapshotChunk event)
///
/// # Then
/// - Response success: true
#[tokio::test]
async fn test_follower_install_snapshot_reports_success_when_apply_succeeds() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let (mut context, _temp_dir) = mock_raft_context_with_temp(graceful_rx, None);

    let mut sm_handler = MockStateMachineHandler::new();
    sm_handler.expect_prepare_snapshot_stream().once().returning(
        |_first_chunk, _remaining, ack_tx, _config| {
            let _ = ack_tx.try_send(SnapshotAck {
                seq: 0,
                status: ChunkStatus::Accepted as i32,
                next_requested: 1,
            });
            Ok(crate::PreparedSnapshot {
                metadata: Default::default(),
                temp_dir: tempfile::tempdir().unwrap(),
            })
        },
    );
    context.handlers.state_machine_handler = Arc::new(sm_handler);
    context.handlers.state_machine_commands =
        fake_command_sink_install_snapshot(Ok(SnapshotApplyResult::Applied {
            last_included: LogId { index: 1, term: 1 },
        }));

    let mut state =
        FollowerState::<MockTypeConfig>::new(1, context.node_config.clone(), None, None, None);

    let (resp_tx, mut resp_rx) = oneshot::channel();
    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();
    let (tx, rx) = mpsc::channel(32);
    tx.send(SnapshotChunk {
        leader_term: 1,
        leader_id: 1,
        ..Default::default()
    })
    .await
    .unwrap();
    drop(tx);
    state
        .handle_inbound_event(
            InboundEvent::InstallSnapshotChunk(rx, resp_tx),
            &context,
            internal_event_tx,
        )
        .await
        .unwrap();

    let response = tokio::time::timeout(std::time::Duration::from_secs(2), &mut resp_rx)
        .await
        .expect("response must arrive within 2s")
        .expect("recv must not fail")
        .expect("response must be Ok");

    assert!(
        response.success,
        "Follower must report success when apply succeeds"
    );
}

/// A snapshot push is the first message a restarted node gets from its leader: the leader-change
/// listener, which `wait_ready()` waits on, must learn who the leader is from it, as it does from
/// an AppendEntries.
///
/// # Given
/// - node 1 restarted in term 3 with its vote for leader 3 already confirmed on disk, so it knows
///   no current leader
///
/// # When
/// - leader 3 pushes a snapshot (the first chunk is the first contact; the install then fails)
///
/// # Then
/// - `LeaderDiscovered(3, 3)` is sent, whether or not the install succeeds: the first chunk has
///   already proved that leader 3 is legitimate
#[tokio::test]
async fn test_follower_install_snapshot_announces_the_leader_it_learns_from_the_first_chunk() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let (mut context, _temp_dir) = mock_raft_context_with_temp(graceful_rx, None);

    let mut sm_handler = MockStateMachineHandler::new();
    sm_handler.expect_prepare_snapshot_stream().once().returning(
        |_first_chunk, _remaining, _ack_tx, _config| {
            Err(crate::SnapshotError::OperationFailed("receive failed".to_string()).into())
        },
    );
    context.handlers.state_machine_handler = Arc::new(sm_handler);

    let restored = HardState {
        current_term: 3,
        voted_for: Some(VotedFor {
            voted_for_id: 3,
            voted_for_term: 3,
        }),
    };
    let mut state = FollowerState::<MockTypeConfig>::new(
        1,
        context.node_config.clone(),
        Some(restored),
        None,
        None,
    );

    let (resp_tx, _resp_rx) = oneshot::channel();
    let (internal_event_tx, mut internal_event_rx) = mpsc::unbounded_channel();
    let (tx, rx) = mpsc::channel(32);
    tx.send(SnapshotChunk {
        leader_term: 3,
        leader_id: 3,
        ..Default::default()
    })
    .await
    .unwrap();
    drop(tx);
    state
        .handle_inbound_event(
            InboundEvent::InstallSnapshotChunk(rx, resp_tx),
            &context,
            internal_event_tx,
        )
        .await
        .unwrap();

    let mut announced = false;
    while let Ok(event) = internal_event_rx.try_recv() {
        if matches!(event, InternalEvent::LeaderDiscovered(3, 3)) {
            announced = true;
        }
    }
    assert!(
        announced,
        "the snapshot path must send LeaderDiscovered(3, 3), like the AppendEntries path"
    );
}

/// The first snapshot chunk from a higher-term leader saves the new term only, never the leader
/// as a vote, and saves it before `LeaderDiscovered` is sent (#516).
///
/// # Given
/// - node 1 is a follower in term 1 with no known leader
///
/// # When
/// - leader 5 pushes a term-2 snapshot (the install then fails; that does not matter here)
///
/// # Then
/// - `save_hard_state` is called once with term 2 and no vote
/// - the save happens before `LeaderDiscovered(5, 2)` is sent, and that event is sent
#[tokio::test]
async fn test_follower_install_snapshot_saves_term_without_vote_before_leader_discovered() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let (mut context, _temp_dir) = mock_raft_context_with_temp(graceful_rx, None);

    let mut sm_handler = MockStateMachineHandler::new();
    sm_handler.expect_prepare_snapshot_stream().once().returning(
        |_first_chunk, _remaining, _ack_tx, _config| {
            Err(crate::SnapshotError::OperationFailed("receive failed".to_string()).into())
        },
    );
    context.handlers.state_machine_handler = Arc::new(sm_handler);

    let (internal_event_tx, internal_event_rx) = mpsc::unbounded_channel();
    let internal_event_rx = Arc::new(std::sync::Mutex::new(internal_event_rx));
    let rx_for_ordering_check = Arc::clone(&internal_event_rx);

    let mut raft_log = MockRaftLog::new();
    raft_log.expect_last_entry_id().returning(|| 0);
    raft_log.expect_last_log_id().returning(|| None);
    raft_log
        .expect_save_hard_state()
        .withf(move |s| {
            assert!(
                rx_for_ordering_check.lock().unwrap().try_recv().is_err(),
                "save_hard_state must be called BEFORE LeaderDiscovered is sent"
            );
            s.current_term == 2 && s.voted_for.is_none()
        })
        .times(1)
        .returning(|_| Ok(()));
    context.storage.raft_log = Arc::new(raft_log);

    let mut state =
        FollowerState::<MockTypeConfig>::new(1, context.node_config.clone(), None, None, None);
    state.shared_state_mut().update_current_term(1);

    let (resp_tx, _resp_rx) = oneshot::channel();
    let (tx, rx) = mpsc::channel(32);
    tx.send(SnapshotChunk {
        leader_term: 2,
        leader_id: 5,
        ..Default::default()
    })
    .await
    .unwrap();
    drop(tx);
    state
        .handle_inbound_event(
            InboundEvent::InstallSnapshotChunk(rx, resp_tx),
            &context,
            internal_event_tx,
        )
        .await
        .unwrap();

    let mut announced = false;
    while let Ok(event) = internal_event_rx.lock().unwrap().try_recv() {
        if matches!(event, InternalEvent::LeaderDiscovered(5, 2)) {
            announced = true;
        }
    }
    assert!(
        announced,
        "the snapshot path must send LeaderDiscovered(5, 2)"
    );
}

/// A snapshot transfer longer than the election timeout must not leave the follower ready to
/// campaign the moment it finishes.
///
/// The handler runs inside the Raft loop, so no tick fires during the transfer; the timer and
/// the leader-contact record were last touched at the first chunk. The leader was alive until
/// the transfer ended, so both must be re-armed when it does.
///
/// # Given
/// - election timeout 30-40 ms, a snapshot install that takes 120 ms
///
/// # When
/// - Leader pushes a snapshot (InstallSnapshotChunk event) and the handler returns
///
/// # Then
/// - the election timer is NOT expired
/// - the guard still sees recent leader contact (within `election_timeout_min`)
#[tokio::test]
async fn test_follower_install_snapshot_rearms_timer_and_guard_after_a_long_transfer() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let (mut context, _temp_dir) = mock_raft_context_with_temp(graceful_rx, None);
    let mut node_config = (*context.node_config).clone();
    node_config.raft.election.election_timeout_min = 30;
    node_config.raft.election.election_timeout_max = 40;
    context.node_config = Arc::new(node_config);

    let mut sm_handler = MockStateMachineHandler::new();
    sm_handler.expect_prepare_snapshot_stream().once().returning(
        |_first_chunk, _remaining, _ack_tx, _config| {
            Ok(crate::PreparedSnapshot {
                metadata: Default::default(),
                temp_dir: tempfile::tempdir().unwrap(),
            })
        },
    );
    context.handlers.state_machine_handler = Arc::new(sm_handler);
    // The Worker needs 120 ms to install: longer than the whole election timeout.
    let (cmd_tx, mut cmd_rx) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        if let Some(StateMachineCommand::InstallSnapshot { response, .. }) = cmd_rx.recv().await {
            tokio::time::sleep(std::time::Duration::from_millis(120)).await;
            let _ = response.send(Ok(SnapshotApplyResult::Applied {
                last_included: LogId { index: 1, term: 1 },
            }));
        }
    });
    context.handlers.state_machine_commands = StateMachineCommandSender::new(cmd_tx);
    // A vote request that reaches the election handler would be granted on term alone.
    let mut election_handler = MockElectionCore::<MockTypeConfig>::new();
    election_handler.expect_handle_vote_request().times(0);
    context.handlers.election_handler = election_handler;
    context.storage.raft_log = Arc::new({
        let mut raft_log = MockRaftLog::new();
        raft_log.expect_last_entry_id().returning(|| 0);
        raft_log.expect_last_log_id().returning(|| None);
        raft_log.expect_save_hard_state().returning(|_| Ok(()));
        raft_log
    });

    let mut state =
        FollowerState::<MockTypeConfig>::new(1, context.node_config.clone(), None, None, None);

    let (resp_tx, _resp_rx) = oneshot::channel();
    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();
    let (tx, rx) = mpsc::channel(32);
    tx.send(SnapshotChunk {
        leader_term: 1,
        leader_id: 1,
        ..Default::default()
    })
    .await
    .unwrap();
    drop(tx);
    state
        .handle_inbound_event(
            InboundEvent::InstallSnapshotChunk(rx, resp_tx),
            &context,
            internal_event_tx,
        )
        .await
        .unwrap();

    assert!(
        !state.is_timer_expired(),
        "the election timer must be re-armed when a long transfer ends"
    );

    // The guard must also see the leader as alive: a disruptive far-higher-term vote request is
    // refused without consulting the election handler and without touching the term.
    let response = send_vote_request(&mut state, &context, GUARD_TEST_INFLATED_TERM, 7).await;
    assert!(
        !response.vote_granted,
        "the leader was alive until the transfer ended, the guard must refuse this vote"
    );
    assert_eq!(
        state.current_term(),
        1,
        "a guarded refusal must not adopt the inflated term"
    );
}

/// #436-adjacent: InstallSnapshotChunk from a stale leader (leader_term < follower's
/// own current_term) must be rejected outright — never reach `prepare_snapshot_stream`
/// — with a response carrying the follower's own (higher) term, mirroring how
/// AppendEntries handles the same situation (`role_state.rs`'s
/// `handle_append_entries_request_workflow`). A legacy/deposed leader that hasn't
/// learned it lost an election yet must not be able to overwrite this follower's
/// state machine.
#[tokio::test]
async fn test_follower_rejects_install_snapshot_from_stale_leader_term() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let (mut context, _temp_dir) = mock_raft_context_with_temp(graceful_rx, None);

    // Never even reached — the term check must short-circuit before it.
    let mut sm_handler = MockStateMachineHandler::new();
    sm_handler.expect_prepare_snapshot_stream().never();
    context.handlers.state_machine_handler = Arc::new(sm_handler);

    let mut state =
        FollowerState::<MockTypeConfig>::new(1, context.node_config.clone(), None, None, None);
    let higher_term = 5;
    state.shared_state_mut().update_current_term(higher_term);

    let (resp_tx, mut resp_rx) = oneshot::channel();
    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();
    let (tx, rx) = mpsc::channel(32);
    tx.send(SnapshotChunk {
        leader_term: higher_term - 1, // stale
        leader_id: 2,
        ..Default::default()
    })
    .await
    .unwrap();
    drop(tx);

    state
        .handle_inbound_event(
            InboundEvent::InstallSnapshotChunk(rx, resp_tx),
            &context,
            internal_event_tx,
        )
        .await
        .unwrap();

    let response = tokio::time::timeout(std::time::Duration::from_secs(2), &mut resp_rx)
        .await
        .expect("response must arrive within 2s")
        .expect("recv must not fail")
        .expect("response must be Ok");

    assert!(
        !response.success,
        "must reject a snapshot pushed by a stale-term leader"
    );
    assert_eq!(
        response.term, higher_term,
        "rejection response must carry the follower's own (higher) term, \
         so the stale leader learns it's stale — mirrors AppendEntriesResponse::higher_term"
    );
    assert_eq!(
        state.current_term(),
        higher_term,
        "rejecting a stale leader must not change the follower's own term"
    );
}

/// C0 baseline (#436): after a successful InstallSnapshotChunk, the current
/// (pre-Worker-unification) code path calls purge_logs_up_to with whatever
/// get_latest_snapshot_metadata() returns at that moment. This test pins down that
/// existing behavior — none of the other 4 install-snapshot tests exercise this
/// branch at all, since they all mock get_latest_snapshot_metadata() to return None.
#[tokio::test]
async fn test_follower_install_snapshot_purges_to_snapshot_boundary_on_success() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let (mut context, _temp_dir) = mock_raft_context_with_temp(graceful_rx, None);
    let expected_boundary = LogId { index: 42, term: 3 };

    let mut sm_handler = MockStateMachineHandler::new();
    sm_handler.expect_prepare_snapshot_stream().once().returning(
        |_first_chunk, _remaining, ack_tx, _config| {
            let _ = ack_tx.try_send(SnapshotAck {
                seq: 0,
                status: ChunkStatus::Accepted as i32,
                next_requested: 1,
            });
            Ok(crate::PreparedSnapshot {
                metadata: Default::default(),
                temp_dir: tempfile::tempdir().unwrap(),
            })
        },
    );
    context.handlers.state_machine_handler = Arc::new(sm_handler);
    context.handlers.state_machine_commands =
        fake_command_sink_install_snapshot(Ok(SnapshotApplyResult::Applied {
            last_included: expected_boundary,
        }));

    // Boundary must come from the Worker's own Applied result, not from re-querying
    // get_latest_snapshot_metadata() after the fact (the race #436 fixes).
    let mut purge_executor = MockPurgeExecutor::new();
    purge_executor
        .expect_execute_purge()
        .withf(move |boundary| *boundary == expected_boundary)
        .times(1)
        .returning(|_| Ok(()));
    context.handlers.purge_executor = Arc::new(purge_executor);

    let mut state =
        FollowerState::<MockTypeConfig>::new(1, context.node_config.clone(), None, None, None);

    let (resp_tx, mut resp_rx) = oneshot::channel();
    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();
    let (tx, rx) = mpsc::channel(32);
    tx.send(SnapshotChunk {
        leader_term: 1,
        leader_id: 1,
        ..Default::default()
    })
    .await
    .unwrap();
    drop(tx);
    state
        .handle_inbound_event(
            InboundEvent::InstallSnapshotChunk(rx, resp_tx),
            &context,
            internal_event_tx,
        )
        .await
        .unwrap();

    let _ = tokio::time::timeout(std::time::Duration::from_secs(2), &mut resp_rx)
        .await
        .expect("response must arrive within 2s");
    // mock drop verifies purge_logs_up_to was called exactly once with expected_boundary
}

/// Regression test (PR #442 review): on a successful InstallSnapshotChunk, the Worker
/// advances `last_applied` to `last_included.index` and this handler schedules a log
/// purge up to that same boundary — but neither step advances `commit_index`. If the
/// leader pushes a snapshot before this follower's `commit_index` has caught up via
/// AppendEntries (e.g. leader crashes/re-elects right after the push), the follower is
/// left with `last_applied` / `last_purged_index` > `commit_index`, breaking the
/// invariant that nothing is ever applied or purged ahead of what `commit_index`
/// confirms as committed.
///
/// # Given
/// - Follower's commit_index starts at 10 (stale, below the snapshot boundary)
/// - Worker reports SnapshotApplyResult::Applied with last_included.index = 42
///
/// # When
/// - Leader pushes a snapshot (InstallSnapshotChunk event)
///
/// # Then
/// - commit_index must advance to at least 42 (the snapshot boundary), not stay at 10
#[tokio::test]
async fn test_follower_install_snapshot_advances_commit_index_to_boundary() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let (mut context, _temp_dir) = mock_raft_context_with_temp(graceful_rx, None);
    let snapshot_boundary = LogId { index: 42, term: 3 };

    let mut sm_handler = MockStateMachineHandler::new();
    sm_handler.expect_prepare_snapshot_stream().once().returning(
        |_first_chunk, _remaining, ack_tx, _config| {
            let _ = ack_tx.try_send(SnapshotAck {
                seq: 0,
                status: ChunkStatus::Accepted as i32,
                next_requested: 1,
            });
            Ok(crate::PreparedSnapshot {
                metadata: Default::default(),
                temp_dir: tempfile::tempdir().unwrap(),
            })
        },
    );
    context.handlers.state_machine_handler = Arc::new(sm_handler);
    context.handlers.state_machine_commands =
        fake_command_sink_install_snapshot(Ok(SnapshotApplyResult::Applied {
            last_included: snapshot_boundary,
        }));

    let mut state =
        FollowerState::<MockTypeConfig>::new(1, context.node_config.clone(), None, None, None);
    state.update_commit_index(10).unwrap();

    let (resp_tx, mut resp_rx) = oneshot::channel();
    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();
    let (tx, rx) = mpsc::channel(32);
    tx.send(SnapshotChunk {
        leader_term: 1,
        leader_id: 1,
        ..Default::default()
    })
    .await
    .unwrap();
    drop(tx);
    state
        .handle_inbound_event(
            InboundEvent::InstallSnapshotChunk(rx, resp_tx),
            &context,
            internal_event_tx,
        )
        .await
        .unwrap();

    let _ = tokio::time::timeout(std::time::Duration::from_secs(2), &mut resp_rx)
        .await
        .expect("response must arrive within 2s");

    assert_eq!(
        state.commit_index(),
        snapshot_boundary.index,
        "commit_index must advance to the installed snapshot boundary — otherwise \
         last_applied/last_purged_index run ahead of commit_index"
    );
}

/// Follower must NOT report success when apply fails after transfer completes (#308).
///
/// # Raft §7 + #308
/// The previous implementation derived success from the last per-chunk ACK status.
/// When all chunks are received (last ACK = Accepted) but apply_snapshot_from_file
/// then fails, the spawned ACK-handler still sends success:true — causing the leader
/// to advance match_index and stop retrying, leaving the follower permanently behind.
///
/// # Given
/// - prepare_snapshot_stream: sends Accepted ACK (transfer succeeded), then returns Err
///   (apply_snapshot_from_file failed)
///
/// # When
/// - Leader pushes a snapshot (InstallSnapshotChunk event)
///
/// # Then
/// - Response MUST be success: false
#[tokio::test]
async fn test_follower_install_snapshot_reports_failure_when_apply_fails_after_transfer() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let (mut context, _temp_dir) = mock_raft_context_with_temp(graceful_rx, None);

    let mut sm_handler = MockStateMachineHandler::new();
    sm_handler.expect_prepare_snapshot_stream().once().returning(
        |_first_chunk, _remaining, ack_tx, _config| {
            // Transfer phase succeeds: all chunks accepted
            let _ = ack_tx.try_send(SnapshotAck {
                seq: 0,
                status: ChunkStatus::Accepted as i32,
                next_requested: 1,
            });
            Ok(crate::PreparedSnapshot {
                metadata: Default::default(),
                temp_dir: tempfile::tempdir().unwrap(),
            })
        },
    );
    context.handlers.state_machine_handler = Arc::new(sm_handler);
    // Apply phase fails inside the Worker (apply_snapshot_from_file returned a
    // non-fatal error) — the follower must absorb it, not propagate.
    context.handlers.state_machine_commands = fake_command_sink_install_snapshot(Err(
        crate::SnapshotError::OperationFailed("apply_snapshot_from_file failed".into()).into(),
    ));

    let mut state =
        FollowerState::<MockTypeConfig>::new(1, context.node_config.clone(), None, None, None);

    let (resp_tx, mut resp_rx) = oneshot::channel();
    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();

    // Follower absorbs the error and continues (does not propagate)
    let (tx, rx) = mpsc::channel(32);
    tx.send(SnapshotChunk {
        leader_term: 1,
        leader_id: 1,
        ..Default::default()
    })
    .await
    .unwrap();
    drop(tx);
    let _ = state
        .handle_inbound_event(
            InboundEvent::InstallSnapshotChunk(rx, resp_tx),
            &context,
            internal_event_tx,
        )
        .await;

    let response = tokio::time::timeout(std::time::Duration::from_secs(2), &mut resp_rx)
        .await
        .expect("response must arrive within 2s")
        .expect("recv must not fail")
        .expect("response must be Ok(SnapshotResponse)");

    assert!(
        !response.success,
        "Follower must NOT report success when apply failed after transfer (got success:true — #308 bug)"
    );
}

/// A fatal install error (e.g. a snapshot boundary conflict — corruption, not a
/// transient failure) must propagate out of `handle_inbound_event` so the Raft loop
/// shuts the node down instead of silently continuing with a possibly-corrupt state
/// (#436). Non-fatal failures are still absorbed; this covers the fatal path only.
#[tokio::test]
async fn test_follower_install_snapshot_fatal_error_propagates() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let (mut context, _temp_dir) = mock_raft_context_with_temp(graceful_rx, None);

    let mut sm_handler = MockStateMachineHandler::new();
    sm_handler.expect_prepare_snapshot_stream().once().returning(
        |_first_chunk, _remaining, ack_tx, _config| {
            let _ = ack_tx.try_send(SnapshotAck {
                seq: 0,
                status: ChunkStatus::Accepted as i32,
                next_requested: 1,
            });
            Ok(crate::PreparedSnapshot {
                metadata: Default::default(),
                temp_dir: tempfile::tempdir().unwrap(),
            })
        },
    );
    context.handlers.state_machine_handler = Arc::new(sm_handler);
    // Install fails with a boundary conflict — fatal, must propagate.
    context.handlers.state_machine_commands =
        fake_command_sink_install_snapshot(Err(crate::SnapshotError::BoundaryConflict {
            index: 5,
            local_term: 1,
            incoming_term: 2,
        }
        .into()));

    let mut state =
        FollowerState::<MockTypeConfig>::new(1, context.node_config.clone(), None, None, None);

    let (resp_tx, mut resp_rx) = oneshot::channel();
    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();

    let (tx, rx) = mpsc::channel(32);
    tx.send(SnapshotChunk {
        leader_term: 1,
        leader_id: 1,
        ..Default::default()
    })
    .await
    .unwrap();
    drop(tx);

    let result = state
        .handle_inbound_event(
            InboundEvent::InstallSnapshotChunk(rx, resp_tx),
            &context,
            internal_event_tx,
        )
        .await;

    // The leader still gets a failure response before the error propagates.
    let _ = tokio::time::timeout(std::time::Duration::from_secs(2), &mut resp_rx)
        .await
        .expect("response must arrive within 2s");

    assert!(
        result.is_err(),
        "a fatal install error must propagate out of handle_inbound_event, got Ok(())"
    );
}

/// The role layer must not reply to the leader until the Worker's response genuinely
/// arrives — proves `install_snapshot(...).await` really blocks on the Worker's oneshot,
/// it doesn't derive success from something earlier (e.g. `prepare_snapshot_stream`
/// finishing, or the last chunk ACK — the exact class of bug #308 was about).
#[tokio::test]
async fn test_follower_install_snapshot_does_not_reply_before_worker_responds() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let (mut context, _temp_dir) = mock_raft_context_with_temp(graceful_rx, None);

    let mut sm_handler = MockStateMachineHandler::new();
    sm_handler.expect_prepare_snapshot_stream().once().returning(
        |_first_chunk, _remaining, ack_tx, _config| {
            let _ = ack_tx.try_send(SnapshotAck {
                seq: 0,
                status: ChunkStatus::Accepted as i32,
                next_requested: 1,
            });
            Ok(crate::PreparedSnapshot {
                metadata: Default::default(),
                temp_dir: tempfile::tempdir().unwrap(),
            })
        },
    );
    context.handlers.state_machine_handler = Arc::new(sm_handler);

    // Fake Worker that withholds its response until explicitly released, so we can
    // observe that the role layer hasn't replied yet while it's still "in flight".
    let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
    let (tx, mut worker_rx) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        if let Some(StateMachineCommand::InstallSnapshot { response, .. }) = worker_rx.recv().await
        {
            let _ = release_rx.await;
            let _ = response.send(Ok(SnapshotApplyResult::Applied {
                last_included: LogId { index: 1, term: 1 },
            }));
        }
    });
    context.handlers.state_machine_commands = StateMachineCommandSender::new(tx);

    let mut state =
        FollowerState::<MockTypeConfig>::new(1, context.node_config.clone(), None, None, None);

    let (resp_tx, mut resp_rx) = oneshot::channel();
    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();
    let (chunk_tx, chunk_rx) = mpsc::channel(32);
    chunk_tx
        .send(SnapshotChunk {
            leader_term: 1,
            leader_id: 1,
            ..Default::default()
        })
        .await
        .unwrap();
    drop(chunk_tx);

    let handle = tokio::spawn(async move {
        state
            .handle_inbound_event(
                InboundEvent::InstallSnapshotChunk(chunk_rx, resp_tx),
                &context,
                internal_event_tx,
            )
            .await
    });

    // Give the handler time to reach the point where it's awaiting the Worker.
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    assert!(
        resp_rx.try_recv().is_err(),
        "response must not be sent before the (fake) Worker replies"
    );

    // Release the fake Worker — only now should the reply follow.
    let _ = release_tx.send(());
    let response = tokio::time::timeout(std::time::Duration::from_secs(2), &mut resp_rx)
        .await
        .expect("response must arrive within 2s")
        .expect("recv must not fail")
        .expect("response must be Ok");
    assert!(
        response.success,
        "must report success once the Worker actually completes"
    );

    handle.await.unwrap().unwrap();
}

/// If the Worker's command channel is already closed (Worker task exited), the role
/// layer must report failure cleanly — not panic — and must not hang.
#[tokio::test]
async fn test_follower_install_snapshot_channel_closed_does_not_panic() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let (mut context, _temp_dir) = mock_raft_context_with_temp(graceful_rx, None);

    let mut sm_handler = MockStateMachineHandler::new();
    sm_handler.expect_prepare_snapshot_stream().once().returning(
        |_first_chunk, _remaining, ack_tx, _config| {
            let _ = ack_tx.try_send(SnapshotAck {
                seq: 0,
                status: ChunkStatus::Accepted as i32,
                next_requested: 1,
            });
            Ok(crate::PreparedSnapshot {
                metadata: Default::default(),
                temp_dir: tempfile::tempdir().unwrap(),
            })
        },
    );
    context.handlers.state_machine_handler = Arc::new(sm_handler);

    // Worker's receiver already dropped — simulates the Worker task having exited.
    let (tx, rx) = mpsc::unbounded_channel();
    drop(rx);
    context.handlers.state_machine_commands = StateMachineCommandSender::new(tx);

    let mut state =
        FollowerState::<MockTypeConfig>::new(1, context.node_config.clone(), None, None, None);

    let (resp_tx, mut resp_rx) = oneshot::channel();
    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();
    let (chunk_tx, chunk_rx) = mpsc::channel(32);
    chunk_tx
        .send(SnapshotChunk {
            leader_term: 1,
            leader_id: 1,
            ..Default::default()
        })
        .await
        .unwrap();
    drop(chunk_tx);

    // Must not panic.
    let _ = state
        .handle_inbound_event(
            InboundEvent::InstallSnapshotChunk(chunk_rx, resp_tx),
            &context,
            internal_event_tx,
        )
        .await;

    let response = tokio::time::timeout(std::time::Duration::from_secs(2), &mut resp_rx)
        .await
        .expect("response must arrive within 2s")
        .expect("recv must not fail")
        .expect("response must be Ok");
    assert!(
        !response.success,
        "must report failure (WorkerUnavailable) when the Worker channel is closed, not panic"
    );
}

/// A failed install must not schedule any purge — purge intent is only submitted after
/// a genuinely successful (or safely-ignored) install, never on failure.
#[tokio::test]
async fn test_follower_install_snapshot_does_not_purge_on_apply_failure() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let (mut context, _temp_dir) = mock_raft_context_with_temp(graceful_rx, None);

    let mut sm_handler = MockStateMachineHandler::new();
    sm_handler.expect_prepare_snapshot_stream().once().returning(
        |_first_chunk, _remaining, ack_tx, _config| {
            let _ = ack_tx.try_send(SnapshotAck {
                seq: 0,
                status: ChunkStatus::Accepted as i32,
                next_requested: 1,
            });
            Ok(crate::PreparedSnapshot {
                metadata: Default::default(),
                temp_dir: tempfile::tempdir().unwrap(),
            })
        },
    );
    context.handlers.state_machine_handler = Arc::new(sm_handler);
    context.handlers.state_machine_commands = fake_command_sink_install_snapshot(Err(
        crate::Error::Fatal("apply_snapshot_from_file failed".into()),
    ));

    let mut purge_executor = MockPurgeExecutor::new();
    purge_executor.expect_execute_purge().never();
    context.handlers.purge_executor = Arc::new(purge_executor);

    let mut state =
        FollowerState::<MockTypeConfig>::new(1, context.node_config.clone(), None, None, None);

    let (resp_tx, mut resp_rx) = oneshot::channel();
    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();
    let (chunk_tx, chunk_rx) = mpsc::channel(32);
    chunk_tx
        .send(SnapshotChunk {
            leader_term: 1,
            leader_id: 1,
            ..Default::default()
        })
        .await
        .unwrap();
    drop(chunk_tx);

    let _ = state
        .handle_inbound_event(
            InboundEvent::InstallSnapshotChunk(chunk_rx, resp_tx),
            &context,
            internal_event_tx,
        )
        .await;

    let _ = tokio::time::timeout(std::time::Duration::from_secs(2), &mut resp_rx).await;
    // mock drop verifies execute_purge was never called
}

/// Regression/pin test (PR #442 review, point A): a snapshot stream that closes before
/// any chunk arrives (a transient transport hiccup — e.g. the leader's connection blipped
/// right after opening the stream) must still get an explicit `SnapshotResponse{success:
/// false}` reply before the handler returns, and must not propagate an error. Leaving the
/// leader to infer failure from a dropped RPC channel — instead of the typed response the
/// rest of this design consistently sends — would make retry/backoff behavior inconsistent
/// with every other failure path in this handler. This pins down follower's existing
/// (already-correct) behavior; the learner-side counterpart of this test is red.
#[tokio::test]
async fn test_follower_install_snapshot_replies_before_returning_when_stream_closes_before_first_chunk()
 {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let (mut context, _temp_dir) = mock_raft_context_with_temp(graceful_rx, None);

    // Must never be reached — the handler must bail out before touching the Worker.
    let mut sm_handler = MockStateMachineHandler::new();
    sm_handler.expect_prepare_snapshot_stream().never();
    context.handlers.state_machine_handler = Arc::new(sm_handler);

    let mut state =
        FollowerState::<MockTypeConfig>::new(1, context.node_config.clone(), None, None, None);

    let (resp_tx, mut resp_rx) = oneshot::channel();
    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();
    let (tx, rx) = mpsc::channel::<SnapshotChunk>(32);
    drop(tx); // stream closes before any chunk arrives

    let result = state
        .handle_inbound_event(
            InboundEvent::InstallSnapshotChunk(rx, resp_tx),
            &context,
            internal_event_tx,
        )
        .await;

    assert!(
        result.is_ok(),
        "an empty/closed snapshot stream is a transient transport hiccup, not fatal — \
         must not propagate an error"
    );

    let response = tokio::time::timeout(std::time::Duration::from_secs(2), &mut resp_rx)
        .await
        .expect("response must arrive within 2s")
        .expect("recv must not fail")
        .expect("response must be Ok(SnapshotResponse)");
    assert!(
        !response.success,
        "must report failure via the typed SnapshotResponse so the leader retries \
         through the normal path, instead of inferring it from a dropped RPC channel"
    );
}

/// Regression/pin test (PR #442 review, point B): a non-fatal error from the Worker's
/// install must not propagate out of `handle_inbound_event` — only genuinely fatal
/// errors (e.g. BoundaryConflict, see `test_follower_install_snapshot_fatal_error_propagates`)
/// should. The existing `..._reports_failure_when_apply_fails_after_transfer` test only
/// checks the response's `success` field and discards the `Result`; this test makes the
/// non-propagation contract itself an explicit assertion. Pins down follower's existing
/// (already-correct) behavior; the learner-side counterpart of this test is red.
#[tokio::test]
async fn test_follower_install_snapshot_non_fatal_apply_error_does_not_propagate() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let (mut context, _temp_dir) = mock_raft_context_with_temp(graceful_rx, None);

    let mut sm_handler = MockStateMachineHandler::new();
    sm_handler.expect_prepare_snapshot_stream().once().returning(
        |_first_chunk, _remaining, ack_tx, _config| {
            let _ = ack_tx.try_send(SnapshotAck {
                seq: 0,
                status: ChunkStatus::Accepted as i32,
                next_requested: 1,
            });
            Ok(crate::PreparedSnapshot {
                metadata: Default::default(),
                temp_dir: tempfile::tempdir().unwrap(),
            })
        },
    );
    context.handlers.state_machine_handler = Arc::new(sm_handler);
    context.handlers.state_machine_commands = fake_command_sink_install_snapshot(Err(
        crate::SnapshotError::OperationFailed("apply_snapshot_from_file failed".into()).into(),
    ));

    let mut state =
        FollowerState::<MockTypeConfig>::new(1, context.node_config.clone(), None, None, None);

    let (resp_tx, mut resp_rx) = oneshot::channel();
    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();
    let (tx, rx) = mpsc::channel(32);
    tx.send(SnapshotChunk {
        leader_term: 1,
        leader_id: 1,
        ..Default::default()
    })
    .await
    .unwrap();
    drop(tx);

    let result = state
        .handle_inbound_event(
            InboundEvent::InstallSnapshotChunk(rx, resp_tx),
            &context,
            internal_event_tx,
        )
        .await;

    assert!(
        result.is_ok(),
        "a non-fatal apply error must be absorbed (warn + continue), not propagated"
    );

    let _ = tokio::time::timeout(std::time::Duration::from_secs(2), &mut resp_rx).await;
}

/// Regression/pin test (PR #442 review, point C): a non-fatal `prepare_snapshot_stream`
/// failure (e.g. a transient transfer/decompress error) must not propagate out of
/// `handle_inbound_event` — it's the same category of transient failure as an
/// apply-phase error, and follower already treats it that way unconditionally (it
/// doesn't even check `is_fatal()` here — every `prepare_snapshot_stream` error is
/// treated as recoverable). Pins down follower's existing (already-correct) behavior;
/// the learner-side counterpart of this test is red.
#[tokio::test]
async fn test_follower_install_snapshot_stream_prepare_failure_does_not_propagate() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let (mut context, _temp_dir) = mock_raft_context_with_temp(graceful_rx, None);

    let mut sm_handler = MockStateMachineHandler::new();
    sm_handler.expect_prepare_snapshot_stream().once().returning(
        |_first_chunk, _remaining, _ack_tx, _config| {
            Err(crate::SnapshotError::OperationFailed("decompress failed".into()).into())
        },
    );
    context.handlers.state_machine_handler = Arc::new(sm_handler);

    let mut state =
        FollowerState::<MockTypeConfig>::new(1, context.node_config.clone(), None, None, None);

    let (resp_tx, mut resp_rx) = oneshot::channel();
    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();
    let (tx, rx) = mpsc::channel(32);
    tx.send(SnapshotChunk {
        leader_term: 1,
        leader_id: 1,
        ..Default::default()
    })
    .await
    .unwrap();
    drop(tx);

    let result = state
        .handle_inbound_event(
            InboundEvent::InstallSnapshotChunk(rx, resp_tx),
            &context,
            internal_event_tx,
        )
        .await;

    assert!(
        result.is_ok(),
        "a non-fatal prepare_snapshot_stream failure must not propagate an error"
    );

    let response = tokio::time::timeout(std::time::Duration::from_secs(2), &mut resp_rx)
        .await
        .expect("response must arrive within 2s")
        .expect("recv must not fail")
        .expect("response must be Ok(SnapshotResponse)");
    assert!(
        !response.success,
        "must report failure via the typed SnapshotResponse"
    );
}

// ============================================================================
// ClusterConf current_leader_id Correctness Tests
// ============================================================================

/// Follower ClusterConf always exposes the current known leader ID.
///
/// Unlike the leader (which must hide its ID until noop commits — see T1/T3 in
/// `event_handling_test.rs`), a follower learns the leader ID exclusively via
/// AppendEntries requests. AppendEntries only arrive after the leader has committed
/// its noop entry, so a follower's `current_leader` is always safe to expose.
///
/// This test documents the intentional asymmetry:
/// - Leader: hides `current_leader_id` until noop commits
/// - Follower: always exposes `current_leader_id` if known (safe by construction)
///
/// # Contract
/// `retrieve_cluster_membership_config` must receive `Some(leader_id)` when the
/// follower has observed at least one AppendEntries from that leader.
///
/// # Test status: PASSES before and after fix (follower behaviour is already correct)
#[tokio::test]
async fn test_follower_cluster_conf_always_exposes_current_leader() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let (mut context, _temp_dir) = mock_raft_context_with_temp(graceful_rx, None);

    let mut membership = MockMembership::new();
    // Assert: follower passes the known leader ID (Some(3)) — never None when leader is known
    membership
        .expect_retrieve_cluster_membership_config()
        .times(1)
        .with(eq(Some(3u32)))
        .returning(|_| ClusterMembership {
            version: 1,
            nodes: vec![],
            current_leader_id: Some(3),
        });
    context.membership = Arc::new(membership);

    let mut state =
        FollowerState::<MockTypeConfig>::new(1, context.node_config.clone(), None, None, None);
    // Simulate: follower learned about leader 3 via AppendEntries (leader already past noop)
    state.shared_state.set_current_leader(3);

    let (resp_tx, resp_rx) = oneshot::channel();
    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();
    assert!(
        state
            .handle_inbound_event(
                InboundEvent::ClusterConf(MetadataRequest {}, resp_tx),
                &context,
                internal_event_tx
            )
            .await
            .is_ok()
    );
    let m = resp_rx.await.unwrap().unwrap();
    assert_eq!(
        m.current_leader_id,
        Some(3),
        "follower must expose known leader ID"
    );
}

// ============================================================================
// Role Transition Tests — scheduled_purge_upto / last_purged_index
// ============================================================================

/// From<&CandidateState>: last_purged_index preserved, scheduled_purge_upto reset.
///
/// Candidate has no scheduled_purge_upto field; the resulting follower always starts
/// with None so it does not replay a stale purge boundary from a prior term.
#[test]
fn test_follower_from_candidate_preserves_last_purged_index_resets_scheduled() {
    let cfg = Arc::new(node_config("/tmp/test_follower_from_candidate_purge"));
    let mut candidate = CandidateState::<MockTypeConfig>::new(1, cfg);
    candidate.last_purged_index = Some(LogId { term: 2, index: 10 });

    let follower = FollowerState::from(&candidate);

    assert_eq!(
        follower.last_purged_index,
        Some(LogId { term: 2, index: 10 })
    );
    assert_eq!(follower.pending_purge_upto, None);
}

/// From<&LeaderState>: both fields preserved across leader-to-follower stepdown.
///
/// A leader with a pending purge intent (scheduled_purge_upto) must hand it off so the
/// follower can resume the purge without recomputing the boundary.
#[test]
fn test_follower_from_leader_preserves_both_purge_fields() {
    let cfg = Arc::new(node_config("/tmp/test_follower_from_leader_purge"));
    let mut leader = LeaderState::<MockTypeConfig>::new(1, cfg);
    leader.last_purged_index = Some(LogId { term: 2, index: 20 });
    leader.scheduled_purge_upto = Some(LogId { term: 2, index: 18 });

    let follower = FollowerState::from(&leader);

    assert_eq!(
        follower.last_purged_index,
        Some(LogId { term: 2, index: 20 })
    );
    assert_eq!(
        follower.pending_purge_upto,
        Some(LogId { term: 2, index: 18 })
    );
}

/// From<&LearnerState>: both fields preserved across learner-to-follower promotion.
#[test]
fn test_follower_from_learner_preserves_both_purge_fields() {
    let cfg = Arc::new(node_config("/tmp/test_follower_from_learner_purge"));
    let mut learner = LearnerState::<MockTypeConfig>::new(1, cfg, None);
    learner.last_purged_index = Some(LogId { term: 1, index: 7 });
    learner.pending_purge_upto = Some(LogId { term: 1, index: 5 });

    let follower = FollowerState::from(&learner);

    assert_eq!(
        follower.last_purged_index,
        Some(LogId { term: 1, index: 7 })
    );
    assert_eq!(
        follower.pending_purge_upto,
        Some(LogId { term: 1, index: 5 })
    );
}

// ============================================================================
// Leader-contact guard on VoteRequest
//
// A follower that heard from a legitimate leader within `election_timeout_min`
// must ignore VoteRequests (Raft dissertation 4.2.3), so a node returning from a
// partition with an inflated term cannot disrupt a healthy leader.
// ============================================================================

const GUARD_TEST_LEADER_TERM: u64 = 2;
const GUARD_TEST_LEADER_ID: u32 = 5;
const GUARD_TEST_INFLATED_TERM: u64 = 2400;

/// Wires the mocks shared by the guard tests. Returns a counter of
/// `save_hard_state` calls so tests can prove a rejection has no side effects.
fn install_guard_test_mocks(
    context: &mut RaftContext<MockTypeConfig>,
    election_handler: MockElectionCore<MockTypeConfig>,
) -> Arc<std::sync::atomic::AtomicUsize> {
    let hard_state_writes = Arc::new(std::sync::atomic::AtomicUsize::new(0));

    let mut replication_handler = MockReplicationCore::new();
    replication_handler.expect_handle_append_entries().returning(|_, _, _| {
        Ok(AppendResponseWithUpdates {
            response: AppendEntriesResponse::success(1, GUARD_TEST_LEADER_TERM, None),
            commit_index_update: None,
        })
    });

    let mut raft_log = MockRaftLog::new();
    raft_log.expect_last_entry_id().returning(|| 0);
    raft_log.expect_last_log_id().returning(|| None);
    let counter = Arc::clone(&hard_state_writes);
    raft_log.expect_save_hard_state().returning(move |_| {
        counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok(())
    });

    context.membership = Arc::new(MockMembership::new());
    context.handlers.replication_handler = replication_handler;
    context.handlers.election_handler = election_handler;
    context.storage.raft_log = Arc::new(raft_log);
    hard_state_writes
}

/// Delivers one legitimate AppendEntries (term >= follower term) so the follower
/// records leader contact. The returned receiver must be kept alive by the caller,
/// otherwise the `LeaderDiscovered` send fails.
async fn follower_hears_leader(
    state: &mut FollowerState<MockTypeConfig>,
    context: &RaftContext<MockTypeConfig>,
) -> mpsc::UnboundedReceiver<InternalEvent> {
    let (internal_event_tx, internal_event_rx) = mpsc::unbounded_channel();
    let request = AppendEntriesRequest {
        term: GUARD_TEST_LEADER_TERM,
        leader_id: GUARD_TEST_LEADER_ID,
        prev_log_index: 0,
        prev_log_term: 1,
        entries: vec![],
        leader_commit_index: 0,
    };
    let (resp_tx, _resp_rx) = oneshot::channel();
    state
        .handle_inbound_event(
            InboundEvent::AppendEntries(request, vec![resp_tx]),
            context,
            internal_event_tx,
        )
        .await
        .unwrap();
    internal_event_rx
}

async fn send_vote_request(
    state: &mut FollowerState<MockTypeConfig>,
    context: &RaftContext<MockTypeConfig>,
    term: u64,
    candidate_id: u32,
) -> VoteResponse {
    let (resp_tx, resp_rx) = oneshot::channel();
    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();
    state
        .handle_inbound_event(
            create_vote_request_event(term, candidate_id, resp_tx),
            context,
            internal_event_tx,
        )
        .await
        .unwrap();
    resp_rx.await.unwrap().unwrap()
}

fn grant_update(
    candidate_id: u32,
    term: u64,
) -> StateUpdate {
    StateUpdate {
        new_voted_for: Some(VotedFor {
            voted_for_id: candidate_id,
            voted_for_term: term,
        }),
        term_update: Some(term),
    }
}

/// Test: a VoteRequest with a far higher term is rejected while the leader is still alive.
///
/// Scenario:
/// - Follower accepted an AppendEntries from the leader (term 2).
/// - Half an `election_timeout_min` later, an isolated node sends a VoteRequest with term 2400.
///
/// Expected:
/// - Rejected without consulting the election handler (it would grant on term alone).
/// - Response carries this follower's own term, not the requester's.
/// - Term unchanged and nothing persisted: adopting 2400 would make this follower reject the real
///   leader's next heartbeat and force it to step down.
#[tokio::test(start_paused = true)]
async fn test_follower_rejects_vote_request_while_leader_contact_is_recent() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let (mut context, _temp_dir) = mock_raft_context_with_temp(graceful_rx, None);

    let mut election_handler = MockElectionCore::<MockTypeConfig>::new();
    election_handler.expect_handle_vote_request().times(0);
    let hard_state_writes = install_guard_test_mocks(&mut context, election_handler);

    let mut state =
        FollowerState::<MockTypeConfig>::new(1, context.node_config.clone(), None, None, None);
    state.shared_state_mut().update_current_term(1);
    let _keep_alive = follower_hears_leader(&mut state, &context).await;
    let writes_before = hard_state_writes.load(std::sync::atomic::Ordering::SeqCst);

    let window =
        tokio::time::Duration::from_millis(context.node_config.raft.election.election_timeout_min);
    tokio::time::advance(window / 2).await;

    let response = send_vote_request(&mut state, &context, GUARD_TEST_INFLATED_TERM, 7).await;

    assert!(!response.vote_granted);
    assert_eq!(response.term, GUARD_TEST_LEADER_TERM);
    assert_eq!(state.current_term(), GUARD_TEST_LEADER_TERM);
    assert_eq!(
        hard_state_writes.load(std::sync::atomic::Ordering::SeqCst),
        writes_before,
        "a guarded rejection must not persist term or vote"
    );
}

/// Test: once `election_timeout_min` has passed without leader contact, VoteRequests are
/// handled normally.
///
/// Expected:
/// - The guard is a time window, not a permanent block: if the leader really died, an election must
///   still be able to proceed.
#[tokio::test(start_paused = true)]
async fn test_follower_handles_vote_request_after_leader_contact_window_expires() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let (mut context, _temp_dir) = mock_raft_context_with_temp(graceful_rx, None);

    let mut election_handler = MockElectionCore::<MockTypeConfig>::new();
    election_handler
        .expect_handle_vote_request()
        .times(1)
        .returning(|_, _, _, _| Ok(grant_update(7, GUARD_TEST_INFLATED_TERM)));
    install_guard_test_mocks(&mut context, election_handler);

    let mut state =
        FollowerState::<MockTypeConfig>::new(1, context.node_config.clone(), None, None, None);
    state.shared_state_mut().update_current_term(1);
    let _keep_alive = follower_hears_leader(&mut state, &context).await;

    let window =
        tokio::time::Duration::from_millis(context.node_config.raft.election.election_timeout_min);
    tokio::time::advance(window + tokio::time::Duration::from_millis(1)).await;

    let response = send_vote_request(&mut state, &context, GUARD_TEST_INFLATED_TERM, 7).await;

    assert!(response.vote_granted);
}

/// Test: a follower that has never heard from a leader (e.g. just restarted) handles
/// VoteRequests normally.
///
/// Expected:
/// - No recorded contact means no guard; startup must not wait out a window.
#[tokio::test(start_paused = true)]
async fn test_follower_without_leader_contact_handles_vote_request() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let (mut context, _temp_dir) = mock_raft_context_with_temp(graceful_rx, None);

    let mut election_handler = MockElectionCore::<MockTypeConfig>::new();
    election_handler
        .expect_handle_vote_request()
        .times(1)
        .returning(|_, _, _, _| Ok(grant_update(7, GUARD_TEST_INFLATED_TERM)));
    install_guard_test_mocks(&mut context, election_handler);

    let mut state =
        FollowerState::<MockTypeConfig>::new(1, context.node_config.clone(), None, None, None);

    let response = send_vote_request(&mut state, &context, GUARD_TEST_INFLATED_TERM, 7).await;

    assert!(response.vote_granted);
}

/// Test: granting a vote does not start a new guard window.
///
/// Scenario:
/// - Leader contact at t0, window expires, follower grants a vote to candidate 7. (Granting resets
///   the election timer, see the #422 test above.)
/// - A moment later, candidate 8 asks for a vote at an even higher term.
///
/// Expected:
/// - The second request reaches the election handler. The guard keys on leader contact only; if it
///   keyed on the election timer, the vote just granted would count as "leader alive" and block a
///   legitimate election.
#[tokio::test(start_paused = true)]
async fn test_follower_granting_vote_does_not_refresh_leader_contact_guard() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let (mut context, _temp_dir) = mock_raft_context_with_temp(graceful_rx, None);

    let mut election_handler = MockElectionCore::<MockTypeConfig>::new();
    election_handler
        .expect_handle_vote_request()
        .times(2)
        .returning(|request, _, _, _| Ok(grant_update(request.candidate_id, request.term)));
    install_guard_test_mocks(&mut context, election_handler);

    let mut state =
        FollowerState::<MockTypeConfig>::new(1, context.node_config.clone(), None, None, None);
    state.shared_state_mut().update_current_term(1);
    let _keep_alive = follower_hears_leader(&mut state, &context).await;

    let window =
        tokio::time::Duration::from_millis(context.node_config.raft.election.election_timeout_min);
    tokio::time::advance(window + tokio::time::Duration::from_millis(1)).await;

    let first = send_vote_request(&mut state, &context, GUARD_TEST_INFLATED_TERM, 7).await;
    tokio::time::advance(tokio::time::Duration::from_millis(1)).await;
    let second = send_vote_request(&mut state, &context, GUARD_TEST_INFLATED_TERM + 1, 8).await;

    assert!(first.vote_granted);
    assert!(second.vote_granted);
}

// ============================================================================
// PreVote requests received by a Follower
//
// The election handler decides (it is mocked here); the Follower's job is to tell it whether
// a live leader is still active, to forward the answer unchanged, and to change nothing:
// no term, no vote, no timer.
// ============================================================================

async fn send_pre_vote_request(
    state: &mut FollowerState<MockTypeConfig>,
    context: &RaftContext<MockTypeConfig>,
    term: u64,
    candidate_id: u32,
) -> VoteResponse {
    let (resp_tx, resp_rx) = oneshot::channel();
    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();
    state
        .handle_inbound_event(
            InboundEvent::ReceivePreVoteRequest(
                VoteRequest {
                    term,
                    candidate_id,
                    last_log_index: 0,
                    last_log_term: 0,
                },
                resp_tx,
            ),
            context,
            internal_event_tx,
        )
        .await
        .unwrap();
    resp_rx.await.unwrap().unwrap()
}

/// An election mock that expects exactly one PreVote and records the `leader_active` it got.
fn pre_vote_election_mock(
    seen_leader_active: Arc<std::sync::atomic::AtomicBool>
) -> MockElectionCore<MockTypeConfig> {
    let mut election_handler = MockElectionCore::<MockTypeConfig>::new();
    election_handler.expect_handle_pre_vote_request().times(1).returning(
        move |_, current_term, _, leader_active| {
            seen_leader_active.store(leader_active, std::sync::atomic::Ordering::SeqCst);
            VoteResponse {
                term: current_term,
                vote_granted: !leader_active,
                last_log_index: 7,
                last_log_term: 3,
            }
        },
    );
    election_handler
}

/// Test: a Follower that never heard from a leader tells the handler no leader is active.
///
/// Expected:
/// - `leader_active == false` and the handler's response is forwarded unchanged.
/// - A node that just restarted must be able to take part in an election at once.
#[tokio::test(start_paused = true)]
async fn test_follower_pre_vote_without_leader_contact_reports_no_active_leader() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let (mut context, _temp_dir) = mock_raft_context_with_temp(graceful_rx, None);
    let seen = Arc::new(std::sync::atomic::AtomicBool::new(true));
    install_guard_test_mocks(&mut context, pre_vote_election_mock(Arc::clone(&seen)));
    let mut state =
        FollowerState::<MockTypeConfig>::new(1, context.node_config.clone(), None, None, None);

    let response = send_pre_vote_request(&mut state, &context, 2, 7).await;

    assert!(!seen.load(std::sync::atomic::Ordering::SeqCst));
    assert!(response.vote_granted);
    assert_eq!((response.last_log_index, response.last_log_term), (7, 3));
}

/// Test: a Follower that heard from a leader within `election_timeout_min` tells the handler a
/// leader is active, so the PreVote is denied.
///
/// Scenario:
/// - AppendEntries from the leader, half a window later a PreVote arrives.
#[tokio::test(start_paused = true)]
async fn test_follower_pre_vote_within_leader_contact_window_reports_active_leader() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let (mut context, _temp_dir) = mock_raft_context_with_temp(graceful_rx, None);
    let seen = Arc::new(std::sync::atomic::AtomicBool::new(false));
    install_guard_test_mocks(&mut context, pre_vote_election_mock(Arc::clone(&seen)));
    let mut state =
        FollowerState::<MockTypeConfig>::new(1, context.node_config.clone(), None, None, None);
    state.shared_state_mut().update_current_term(1);
    let _keep_alive = follower_hears_leader(&mut state, &context).await;

    let window =
        tokio::time::Duration::from_millis(context.node_config.raft.election.election_timeout_min);
    tokio::time::advance(window / 2).await;

    let response = send_pre_vote_request(&mut state, &context, 9, 7).await;

    assert!(seen.load(std::sync::atomic::Ordering::SeqCst));
    assert!(!response.vote_granted);
}

/// Test: once the window has passed without leader contact, the Follower no longer reports an
/// active leader (the guard is a time window, not a permanent block).
#[tokio::test(start_paused = true)]
async fn test_follower_pre_vote_after_leader_contact_window_reports_no_active_leader() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let (mut context, _temp_dir) = mock_raft_context_with_temp(graceful_rx, None);
    let seen = Arc::new(std::sync::atomic::AtomicBool::new(true));
    install_guard_test_mocks(&mut context, pre_vote_election_mock(Arc::clone(&seen)));
    let mut state =
        FollowerState::<MockTypeConfig>::new(1, context.node_config.clone(), None, None, None);
    state.shared_state_mut().update_current_term(1);
    let _keep_alive = follower_hears_leader(&mut state, &context).await;

    let window =
        tokio::time::Duration::from_millis(context.node_config.raft.election.election_timeout_min);
    tokio::time::advance(window + tokio::time::Duration::from_millis(1)).await;

    send_pre_vote_request(&mut state, &context, 9, 7).await;

    assert!(!seen.load(std::sync::atomic::Ordering::SeqCst));
}

/// Test: answering a PreVote changes nothing on the Follower, granted or denied.
///
/// Expected:
/// - Term unchanged, nothing persisted, election timer untouched. A PreVote that reset the timer
///   would let a node that cannot win keep every other follower from ever timing out.
#[tokio::test(start_paused = true)]
async fn test_follower_pre_vote_changes_no_state() {
    for contact_leader_first in [false, true] {
        let (_graceful_tx, graceful_rx) = watch::channel(());
        let (mut context, _temp_dir) = mock_raft_context_with_temp(graceful_rx, None);
        let seen = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let hard_state_writes =
            install_guard_test_mocks(&mut context, pre_vote_election_mock(Arc::clone(&seen)));
        let mut state =
            FollowerState::<MockTypeConfig>::new(1, context.node_config.clone(), None, None, None);
        state.shared_state_mut().update_current_term(1);
        let _keep_alive = if contact_leader_first {
            Some(follower_hears_leader(&mut state, &context).await)
        } else {
            None
        };
        let term_before = state.current_term();
        let deadline_before = state.timer.next_deadline;
        let writes_before = hard_state_writes.load(std::sync::atomic::Ordering::SeqCst);

        send_pre_vote_request(&mut state, &context, 99, 7).await;

        assert_eq!(state.current_term(), term_before);
        assert_eq!(state.timer.next_deadline, deadline_before);
        assert_eq!(
            hard_state_writes.load(std::sync::atomic::Ordering::SeqCst),
            writes_before,
            "contact_leader_first={contact_leader_first}: a PreVote must not persist anything"
        );
    }
}

// ============================================================================
// A node that is not an active voter must never campaign
//
// A removed (or never-promoted) node that keeps timing out would otherwise start elections whose
// quorum math counts its own vote as part of the cluster: with 4 real voters it needs only
// "own vote + 2 grants = 3 of 5" although a majority of the 4 voters is 3 grants.
//
// `Membership::voters()` lists the OTHER active voters (it never contains this node), so "am I a
// voter" is answered by this node's own membership entry: present and `Active`.
// ============================================================================

fn membership_with_own_status(
    own_status: Option<d_engine_proto::common::NodeStatus>
) -> Arc<MockMembership<MockTypeConfig>> {
    let mut membership = MockMembership::new();
    membership.expect_retrieve_node_meta().returning(move |id| {
        own_status.map(|status| d_engine_proto::server::cluster::NodeMeta {
            id,
            address: format!("http://127.0.0.1:{}", 55000 + id),
            role: NodeRole::Follower.into(),
            status: status as i32,
        })
    });
    membership.expect_is_single_node_cluster().returning(|| false);
    Arc::new(membership)
}

/// Ticks a Follower whose election timer has expired, with this node's own membership entry as
/// given, and returns whether it asked to become a Candidate.
async fn follower_tick_requests_candidacy(
    own_status: Option<d_engine_proto::common::NodeStatus>
) -> (bool, bool) {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let (mut context, _temp_dir) = mock_raft_context_with_temp(graceful_rx, None);
    context.membership = membership_with_own_status(own_status);
    let mut state =
        FollowerState::<MockTypeConfig>::new(1, context.node_config.clone(), None, None, None);
    let (internal_event_tx, mut internal_event_rx) = mpsc::unbounded_channel();
    let (event_tx, _event_rx) = mpsc::channel(1);
    let max = context.node_config.raft.election.election_timeout_max;
    tokio::time::advance(tokio::time::Duration::from_millis(max + 1)).await;
    assert!(
        state.is_timer_expired(),
        "precondition: the election timer expired"
    );

    state.tick(&internal_event_tx, &event_tx, &context).await.unwrap();

    let requested = matches!(
        internal_event_rx.try_recv(),
        Ok(InternalEvent::BecomeCandidate)
    );
    (requested, !state.is_timer_expired())
}

/// Test: a Follower that was removed from the membership (no entry for itself) does not start an
/// election, and its timer is re-armed so it does not spin.
#[tokio::test(start_paused = true)]
async fn test_follower_tick_does_not_start_election_when_removed_from_membership() {
    let (requested, rearmed) = follower_tick_requests_candidacy(None).await;

    assert!(!requested, "a removed node must not become a candidate");
    assert!(
        rearmed,
        "the timer must be re-armed so the node does not spin"
    );
}

/// Test: a node that is only a learner (`Promotable`, not yet `Active`) does not campaign.
#[tokio::test(start_paused = true)]
async fn test_follower_tick_does_not_start_election_when_not_yet_active() {
    let (requested, _) =
        follower_tick_requests_candidacy(Some(d_engine_proto::common::NodeStatus::Promotable))
            .await;

    assert!(!requested);
}

/// Test: an `Active` voter still starts an election on timeout (the other side of the boundary).
#[tokio::test(start_paused = true)]
async fn test_follower_tick_starts_election_when_an_active_voter() {
    let (requested, _) =
        follower_tick_requests_candidacy(Some(d_engine_proto::common::NodeStatus::Active)).await;

    assert!(requested);
}

/// Test: a follower rejects a write with NOT_LEADER.
///
/// Why: a write that reaches a non-leader must be redirected, never silently dropped or
/// accepted.
#[tokio::test]
async fn test_handle_client_propose_redirects_to_leader() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let (context, _temp_dir) = mock_context_with_leader_address(graceful_rx, 2, "127.0.0.1:9082");
    let mut state =
        FollowerState::<MockTypeConfig>::new(1, context.node_config.clone(), None, None, None);
    state.shared_state().set_current_leader(2);

    let (resp_tx, resp_rx) = oneshot::channel();
    let cmd = ClientCmd::propose(
        ClientWriteRequest {
            client_id: 1,
            command: Some(bytes::Bytes::from(
                WriteCommand::delete(bytes::Bytes::new()).encode_to_vec(),
            )),
        },
        resp_tx,
    );
    state.push_client_cmd(cmd, &context);

    let result = resp_rx.await.expect("channel should not be closed");
    assert_eq!(result.expect("Ok response").error, ErrorCode::NotLeader);
}

// ============================================================================
// InstallSnapshotChunk: dropping local entries that conflict with the snapshot
// ============================================================================

/// Follower context whose snapshot stream yields a snapshot ending at `boundary`, whose log holds
/// `local_term_at_boundary` at that index, and that records the order of log truncation and
/// snapshot install in the returned list.
///
/// `expect_truncate_from`: `Some(from)` requires exactly one `truncate_from(from)`; `None`
/// requires that the log is never truncated.
fn snapshot_conflict_context(
    graceful_rx: watch::Receiver<()>,
    boundary: LogId,
    local_term_at_boundary: Option<u64>,
    expect_truncate_from: Option<u64>,
) -> (
    RaftContext<MockTypeConfig>,
    tempfile::TempDir,
    Arc<std::sync::Mutex<Vec<&'static str>>>,
) {
    let (mut context, temp_dir) = mock_raft_context_with_temp(graceful_rx, None);
    let steps = Arc::new(std::sync::Mutex::new(Vec::new()));

    let mut sm_handler = MockStateMachineHandler::new();
    sm_handler.expect_prepare_snapshot_stream().once().returning(
        move |_first_chunk, _remaining, ack_tx, _config| {
            let _ = ack_tx.try_send(SnapshotAck {
                seq: 0,
                status: ChunkStatus::Accepted as i32,
                next_requested: 1,
            });
            Ok(crate::PreparedSnapshot {
                metadata: d_engine_proto::server::storage::SnapshotMetadata {
                    last_included: Some(boundary),
                    ..Default::default()
                },
                temp_dir: tempfile::tempdir().unwrap(),
            })
        },
    );
    context.handlers.state_machine_handler = Arc::new(sm_handler);

    let (tx, mut rx) = mpsc::unbounded_channel();
    let install_steps = steps.clone();
    tokio::spawn(async move {
        if let Some(StateMachineCommand::InstallSnapshot { response, .. }) = rx.recv().await {
            install_steps.lock().unwrap().push("install");
            let _ = response.send(Ok(SnapshotApplyResult::Applied {
                last_included: boundary,
            }));
        }
    });
    context.handlers.state_machine_commands = StateMachineCommandSender::new(tx);

    let mut raft_log = mock_raft_log();
    raft_log
        .expect_entry_term()
        .with(eq(boundary.index))
        .returning(move |_| local_term_at_boundary);
    match expect_truncate_from {
        Some(from) => {
            let truncate_steps = steps.clone();
            raft_log.expect_truncate_from().with(eq(from)).times(1).returning(move |_| {
                truncate_steps.lock().unwrap().push("truncate");
                Ok(())
            });
        }
        None => {
            raft_log.expect_truncate_from().never();
        }
    }
    context.storage.raft_log = Arc::new(raft_log);

    (context, temp_dir, steps)
}

/// Pushes one snapshot chunk to `state`; returns the handler result and the response sent back
/// to the leader, if any.
async fn push_snapshot(
    state: &mut FollowerState<MockTypeConfig>,
    context: &RaftContext<MockTypeConfig>,
) -> (
    crate::Result<()>,
    Option<d_engine_proto::server::storage::SnapshotResponse>,
) {
    let (resp_tx, mut resp_rx) = oneshot::channel();
    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();
    let (tx, rx) = mpsc::channel(32);
    tx.send(SnapshotChunk {
        leader_term: 1,
        leader_id: 1,
        ..Default::default()
    })
    .await
    .unwrap();
    drop(tx);

    let result = state
        .handle_inbound_event(
            InboundEvent::InstallSnapshotChunk(rx, resp_tx),
            context,
            internal_event_tx,
        )
        .await;
    let response = tokio::time::timeout(std::time::Duration::from_millis(500), &mut resp_rx)
        .await
        .ok()
        .and_then(|r| r.ok())
        .and_then(|r| r.ok());
    (result, response)
}

/// The local log disagrees with the snapshot at its boundary: drop every entry after the
/// boundary, durably, before installing the snapshot.
///
/// Scenario (#400): the follower holds 1..10 from term 2; the leader's snapshot ends at (9, 4).
/// Index 10 belongs to a history the leader does not share. If it stayed, the follower would
/// report (10, 2) as its last log position and could vote for a candidate missing (9, 4).
/// Truncating before the install means a crash in between leaves only a node that is behind.
#[tokio::test]
async fn test_install_snapshot_drops_entries_after_a_conflicting_boundary_first() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let boundary = LogId { index: 9, term: 4 };
    let (context, _temp_dir, steps) =
        snapshot_conflict_context(graceful_rx, boundary, Some(2), Some(10));
    let mut state =
        FollowerState::<MockTypeConfig>::new(1, context.node_config.clone(), None, None, None);

    let (result, response) = push_snapshot(&mut state, &context).await;

    result.unwrap();
    assert!(response.expect("leader must get a response").success);
    assert_eq!(
        *steps.lock().unwrap(),
        vec!["truncate", "install"],
        "entries after the boundary must be dropped before the snapshot is installed"
    );
}

/// The local log agrees with the snapshot at its boundary: entries after it continue the
/// leader's history and may already be acknowledged, so they are kept.
#[tokio::test]
async fn test_install_snapshot_keeps_entries_after_a_matching_boundary() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let boundary = LogId { index: 9, term: 4 };
    let (context, _temp_dir, steps) =
        snapshot_conflict_context(graceful_rx, boundary, Some(4), None);
    let mut state =
        FollowerState::<MockTypeConfig>::new(1, context.node_config.clone(), None, None, None);

    let (result, response) = push_snapshot(&mut state, &context).await;

    result.unwrap();
    assert!(response.expect("leader must get a response").success);
    assert_eq!(*steps.lock().unwrap(), vec!["install"]);
}

/// The local log ends before the snapshot boundary: there is nothing after the boundary to drop.
#[tokio::test]
async fn test_install_snapshot_truncates_nothing_when_the_log_is_shorter() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let boundary = LogId { index: 9, term: 4 };
    let (context, _temp_dir, steps) = snapshot_conflict_context(graceful_rx, boundary, None, None);
    let mut state =
        FollowerState::<MockTypeConfig>::new(1, context.node_config.clone(), None, None, None);

    let (result, response) = push_snapshot(&mut state, &context).await;

    result.unwrap();
    assert!(response.expect("leader must get a response").success);
    assert_eq!(*steps.lock().unwrap(), vec!["install"]);
}

/// The local entry at the boundary is committed but differs from the snapshot: two different
/// entries are committed at the same index, so safety is already broken. Fail fast without
/// touching the log or installing — repairing it would hide the violation.
///
/// The state machine's own boundary check does not catch this when the conflicting entry is
/// committed but not yet applied.
#[tokio::test]
async fn test_install_snapshot_conflicting_with_a_committed_entry_is_fatal() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let boundary = LogId { index: 9, term: 4 };
    let (context, _temp_dir, steps) =
        snapshot_conflict_context(graceful_rx, boundary, Some(2), None);
    let mut state =
        FollowerState::<MockTypeConfig>::new(1, context.node_config.clone(), None, None, None);
    state.update_commit_index(9).unwrap();

    let (result, response) = push_snapshot(&mut state, &context).await;

    let err = result.expect_err("a conflict with a committed entry must stop the node");
    assert!(err.is_fatal(), "expected a fatal error, got {err:?}");
    assert!(
        steps.lock().unwrap().is_empty(),
        "the log must not be truncated and the snapshot must not be installed"
    );
    assert!(
        response.is_none_or(|r| !r.success),
        "the leader must not be told the install succeeded"
    );
}

/// Two identical vote requests from candidate 1 for term 100 are handled one after the other, and
/// every save of the vote fails with the I/O error a real storage engine returns.
///
/// Neither may be answered `vote_granted: true`. Before the fix, the first request kept the vote
/// in memory although the save failed; the second saw "nothing changed", skipped the save and
/// granted. After a restart the node no longer knows it voted and can vote for another candidate
/// in term 100, so two leaders can win the same term.
#[tokio::test]
async fn test_handle_vote_request_repeated_after_failed_save_is_not_granted() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let (mut context, _temp_dir) = mock_raft_context_with_temp(graceful_rx, None);

    let mut election_handler = MockElectionCore::<MockTypeConfig>::new();
    election_handler.expect_handle_vote_request().returning(|_, _, _, _| {
        Ok(StateUpdate {
            new_voted_for: Some(VotedFor {
                voted_for_id: 1,
                voted_for_term: 100,
            }),
            term_update: Some(100),
        })
    });
    context.handlers.election_handler = election_handler;

    let mut raft_log = MockRaftLog::new();
    raft_log.expect_last_log_id().returning(|| None);
    raft_log.expect_save_hard_state().returning(|_| {
        Err(crate::StorageError::IoError(std::io::Error::other("disk full")).into())
    });
    context.storage.raft_log = Arc::new(raft_log);

    let mut state =
        FollowerState::<MockTypeConfig>::new(1, context.node_config.clone(), None, None, None);
    let term_before = state.current_term();
    let vote_before = state.voted_for().unwrap();

    for attempt in 1..=2 {
        let (resp_tx, mut resp_rx) = oneshot::channel();
        let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();
        let result = state
            .handle_inbound_event(
                create_vote_request_event(100, 1, resp_tx),
                &context,
                internal_event_tx,
            )
            .await;

        assert!(
            result.is_err(),
            "request {attempt}: a vote that could not be saved must be reported as an error"
        );
        if let Ok(Ok(response)) = resp_rx.try_recv() {
            assert!(
                !response.vote_granted,
                "request {attempt}: granted a vote that is not on disk"
            );
        }
    }

    assert_eq!(
        state.current_term(),
        term_before,
        "the unsaved term must not be kept"
    );
    assert_eq!(
        state.voted_for().unwrap(),
        vote_before,
        "the unsaved vote must not be kept"
    );
}

/// Follower -> Candidate -> Follower: each role draws its election timeout from where the
/// previous role stopped. If a role change started the generator over, a node would replay
/// the same timeouts after every failed election. Time is paused, so a deadline is
/// exactly `now + draw`.
#[tokio::test(start_paused = true)]
async fn test_follower_candidate_follower_round_trip_carries_on_the_rng_sequence() {
    let cfg = Arc::new(node_config(
        "/tmp/test_round_trip_carries_on_the_rng_sequence",
    ));
    let range = (
        cfg.raft.election.election_timeout_min,
        cfg.raft.election.election_timeout_max,
    );
    let mut reference = crate::raft_role::SharedState::new(1, None, None, Some(7)).rng;
    let draws: Vec<_> = (0..3)
        .map(|_| crate::ElectionTimer::random_duration(range.0, range.1, &mut reference))
        .collect();
    assert_ne!(
        draws[0], draws[2],
        "seed must give distinct first and third draws"
    );

    let follower = FollowerState::<MockTypeConfig>::new(1, cfg, None, None, Some(7));
    assert_eq!(
        follower.timer.next_deadline(),
        tokio::time::Instant::now() + draws[0]
    );

    let mut candidate = CandidateState::from(&follower);
    candidate.reset_timer();
    let follower = FollowerState::from(&candidate);

    assert_eq!(
        follower.timer.next_deadline(),
        tokio::time::Instant::now() + draws[2]
    );
}

// ============================================================================
// Leader tracking (#516): the leader is kept in memory only, never written as a vote.
//
// `current_leader` is either empty or the leader of the current term: a term increase clears it,
// and a heartbeat announces its sender (`LeaderDiscovered`) only when it differs from the
// remembered leader. The vote on disk records the vote and nothing else.
// ============================================================================

/// A follower context whose AppendEntries always succeed, recording every saved hard state.
fn leader_tracking_context(
    graceful_rx: watch::Receiver<()>
) -> (
    RaftContext<MockTypeConfig>,
    tempfile::TempDir,
    Arc<std::sync::Mutex<Vec<HardState>>>,
) {
    let (mut context, temp_dir) = mock_raft_context_with_temp(graceful_rx, None);

    let mut replication_handler = MockReplicationCore::new();
    replication_handler.expect_handle_append_entries().returning(|request, _, _| {
        Ok(AppendResponseWithUpdates {
            response: AppendEntriesResponse::success(1, request.term, None),
            commit_index_update: None,
        })
    });
    context.handlers.replication_handler = replication_handler;
    context.membership = Arc::new(MockMembership::new());

    let saved = Arc::new(std::sync::Mutex::new(Vec::new()));
    let recorder = Arc::clone(&saved);
    let mut raft_log = MockRaftLog::new();
    raft_log.expect_last_entry_id().returning(|| 0);
    raft_log.expect_last_log_id().returning(|| None);
    raft_log.expect_save_hard_state().returning(move |s| {
        recorder.lock().unwrap().push(*s);
        Ok(())
    });
    context.storage.raft_log = Arc::new(raft_log);

    (context, temp_dir, saved)
}

/// Delivers one AppendEntries from `leader_id` at `term` and returns the leaders it announced.
async fn deliver_heartbeat(
    state: &mut FollowerState<MockTypeConfig>,
    context: &RaftContext<MockTypeConfig>,
    term: u64,
    leader_id: u32,
) -> Vec<(u32, u64)> {
    let request = AppendEntriesRequest {
        term,
        leader_id,
        prev_log_index: 0,
        prev_log_term: 0,
        entries: vec![],
        leader_commit_index: 0,
    };
    let (resp_tx, _resp_rx) = oneshot::channel();
    let (internal_event_tx, mut internal_event_rx) = mpsc::unbounded_channel();
    state
        .handle_inbound_event(
            InboundEvent::AppendEntries(request, vec![resp_tx]),
            context,
            internal_event_tx,
        )
        .await
        .unwrap();

    let mut announced = Vec::new();
    while let Ok(event) = internal_event_rx.try_recv() {
        if let InternalEvent::LeaderDiscovered(id, t) = event {
            announced.push((id, t));
        }
    }
    announced
}

/// Story: node 1 follows leader 3 in term 5. Leader 3 dies; node 5 wins term 6 and its first
/// heartbeat reaches node 1. Node 1 must announce node 5: clients still waiting on leader 3
/// have to be told where to go.
#[tokio::test]
async fn test_follower_heartbeat_from_a_new_leader_in_a_later_term_is_announced() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let (context, _temp_dir, _saved) = leader_tracking_context(graceful_rx);
    let mut node =
        FollowerState::<MockTypeConfig>::new(1, context.node_config.clone(), None, None, None);
    node.shared_state_mut().update_current_term(5);
    node.shared_state().set_current_leader(3);

    let announced = deliver_heartbeat(&mut node, &context, 6, 5).await;

    assert_eq!(announced, vec![(5, 6)]);
    assert_eq!(node.shared_state().current_leader(), Some(5));
}

/// Story: node 3 led term 5. A partition makes node 1 lose contact; node 3 wins again in term 6
/// and its heartbeat reaches node 1. Same node, but a new term: node 1 must announce it, or
/// anyone waiting for a term-6 leader waits forever. Comparing leader ids alone would miss this
/// unless the term increase first forgets the term-5 leader.
#[tokio::test]
async fn test_follower_heartbeat_from_the_same_leader_in_a_later_term_is_announced() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let (context, _temp_dir, _saved) = leader_tracking_context(graceful_rx);
    let mut node =
        FollowerState::<MockTypeConfig>::new(1, context.node_config.clone(), None, None, None);
    node.shared_state_mut().update_current_term(5);
    node.shared_state().set_current_leader(3);

    let announced = deliver_heartbeat(&mut node, &context, 6, 3).await;

    assert_eq!(announced, vec![(3, 6)]);
    assert_eq!(node.shared_state().current_leader(), Some(3));
}

/// Story: node 1 follows leader 3 in term 4 and restarts. It loads term 4 and its vote from
/// disk, but remembers no leader, so it cannot route clients. Leader 3's first heartbeat must be
/// announced; the next one must not be announced again. Neither heartbeat writes to disk: the
/// term is unchanged and the vote is not touched.
#[tokio::test]
async fn test_follower_after_restart_announces_the_leader_once_without_saving() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let (context, _temp_dir, saved) = leader_tracking_context(graceful_rx);
    let on_disk = HardState {
        current_term: 4,
        voted_for: Some(VotedFor {
            voted_for_id: 3,
            voted_for_term: 4,
        }),
    };
    let mut node = FollowerState::<MockTypeConfig>::new(
        1,
        context.node_config.clone(),
        Some(on_disk),
        None,
        None,
    );
    assert_eq!(
        node.shared_state().current_leader(),
        None,
        "setup: a restarted node knows no leader"
    );

    let first = deliver_heartbeat(&mut node, &context, 4, 3).await;
    let second = deliver_heartbeat(&mut node, &context, 4, 3).await;

    assert_eq!(
        first,
        vec![(3, 4)],
        "the leader is announced again after a restart"
    );
    assert!(
        second.is_empty(),
        "a known leader's heartbeat is not announced again"
    );
    assert!(
        saved.lock().unwrap().is_empty(),
        "same-term heartbeats write nothing"
    );
}

/// Story: nodes 1 and 2 both campaign in term 2; node 1 votes for itself, node 2 wins. When
/// node 2's heartbeat arrives, node 1 learns its leader but its vote stays its own: a node casts
/// one vote per term and never rewrites it. Nothing is saved, since the term does not change.
#[tokio::test]
async fn test_follower_heartbeat_in_the_same_term_keeps_its_own_vote() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let (context, _temp_dir, saved) = leader_tracking_context(graceful_rx);
    let own_vote = VotedFor {
        voted_for_id: 1,
        voted_for_term: 2,
    };
    let on_disk = HardState {
        current_term: 2,
        voted_for: Some(own_vote),
    };
    let mut node = FollowerState::<MockTypeConfig>::new(
        1,
        context.node_config.clone(),
        Some(on_disk),
        None,
        None,
    );

    let announced = deliver_heartbeat(&mut node, &context, 2, 2).await;

    assert_eq!(announced, vec![(2, 2)]);
    assert_eq!(
        node.voted_for().unwrap(),
        Some(own_vote),
        "the term-2 vote is unchanged"
    );
    assert!(
        saved.lock().unwrap().is_empty(),
        "nothing is written to disk"
    );
}

/// Story: node 1 follows leader 3 in term 5. Leader 3 goes quiet; candidate 5 asks for votes in
/// term 6 and node 1 grants. No leader exists yet in term 6: node 1 must forget leader 3 and must
/// not announce candidate 5 as a leader.
#[tokio::test]
async fn test_follower_granting_a_vote_in_a_later_term_forgets_the_leader_and_announces_none() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let (mut context, _temp_dir, _saved) = leader_tracking_context(graceful_rx);
    let mut election_handler = MockElectionCore::<MockTypeConfig>::new();
    election_handler.expect_handle_vote_request().times(1).returning(|_, _, _, _| {
        Ok(StateUpdate {
            new_voted_for: Some(VotedFor {
                voted_for_id: 5,
                voted_for_term: 6,
            }),
            term_update: Some(6),
        })
    });
    context.handlers.election_handler = election_handler;
    let mut node =
        FollowerState::<MockTypeConfig>::new(1, context.node_config.clone(), None, None, None);
    node.shared_state_mut().update_current_term(5);
    node.shared_state().set_current_leader(3);

    let (resp_tx, resp_rx) = oneshot::channel();
    let (internal_event_tx, mut internal_event_rx) = mpsc::unbounded_channel();
    node.handle_inbound_event(
        create_vote_request_event(6, 5, resp_tx),
        &context,
        internal_event_tx,
    )
    .await
    .unwrap();

    assert!(
        resp_rx.await.unwrap().unwrap().vote_granted,
        "precondition: vote granted"
    );
    assert_eq!(
        node.shared_state().current_leader(),
        None,
        "leader 3 led term 5, not term 6"
    );
    while let Ok(event) = internal_event_rx.try_recv() {
        assert!(
            !matches!(event, InternalEvent::LeaderDiscovered(..)),
            "a vote for a candidate is not a leader, got {event:?}"
        );
    }
}
