//! Tests verifying that `become_follower()` revokes the read lease.
//!
//! Safety invariant: a stepped-down leader must not allow ReadActor to serve
//! stale lease reads. The shared `Arc<ReadLease>` must be invalid immediately
//! after `become_follower()` returns so any concurrent ReadActor check fails.
//!
//! # Coverage
//! - Direct call: `become_follower()` revokes lease (unit pin)
//! - End-to-end: higher-term VoteRequest → BecomeFollower → become_follower() → lease invalid
//! - End-to-end: higher-term AppendEntries → BecomeFollower → become_follower() → lease invalid
//! - End-to-end: higher-term AppendResult → BecomeFollower → become_follower() → lease invalid

use std::sync::Arc;

use d_engine_proto::server::election::VoteRequest;
use d_engine_proto::server::replication::AppendEntriesRequest;
use d_engine_proto::server::replication::AppendEntriesResponse;
use tokio::sync::mpsc;
use tokio::sync::watch;

use crate::RaftNodeConfig;
use crate::event::InboundEvent;
use crate::now_ms;
use crate::raft_role::leader_state::LeaderState;
use crate::raft_role::role_state::RaftRoleState;
use crate::test_utils::MockBuilder;
use crate::test_utils::mock::MockTypeConfig;
use tokio::sync::oneshot;

/// Simulates a quorum ACK of a heartbeat sent just now, with the noop already applied.
/// Goes through the real `update_lease_timestamp`, so whatever it records (read lease,
/// quorum-ack time) is recorded exactly as in production.
fn simulate_quorum_ack(state: &mut LeaderState<MockTypeConfig>) {
    state.noop_log_id = Some(1);
    state.last_heartbeat_send_ts = now_ms();
    state.test_renew_lease_from_send_ts(60_000, 1);
}

/// become_follower() revokes the shared Arc<ReadLease> so ReadActor immediately
/// returns LeaseInvalid on the very next is_valid() check.
///
/// This pins the safety contract: after step-down the ReadActor fast path is
/// blocked regardless of when (before or after) its thread checks the lease.
#[tokio::test]
async fn test_become_follower_revokes_read_lease() {
    let mut state = LeaderState::<MockTypeConfig>::new(1, RaftNodeConfig::default().into());

    // Clone Arc before step-down to observe the shared lease from the outside
    // (simulates what ReadActor holds).
    let lease = Arc::clone(&state.shared_state.read_lease);

    // Renew with a generous 60-second deadline.
    state.test_update_lease_timestamp();
    assert!(
        state.is_lease_valid(),
        "precondition: lease must be valid before become_follower()"
    );
    assert!(
        lease.is_valid(now_ms()),
        "precondition: same Arc must also report valid"
    );

    // Transition to follower — must call lease.revoke() atomically.
    let _ = state.become_follower().expect("become_follower must succeed");

    // The shared Arc<ReadLease> must now be invalid.
    assert!(
        !lease.is_valid(now_ms()),
        "become_follower() must revoke the shared Arc<ReadLease>"
    );
}

/// A leader with a valid lease rejects a higher-term VoteRequest instead of stepping down.
///
/// Scenario:
/// - Leader (term 1) has a valid lease: a quorum acknowledged it within the lease window.
/// - A node returning from a partition asks for a vote with an inflated term (999).
///
/// Expected:
/// - No `BecomeFollower` event: the cluster is healthy, so the returning node must not force a
///   re-election.
/// - Response is a rejection carrying the leader's own term.
#[tokio::test]
async fn test_receive_higher_term_vote_request_with_valid_lease_is_rejected() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let context = MockBuilder::new(graceful_rx)
        .with_db_path("/tmp/test_vote_request_valid_lease_rejected")
        .build_context();

    let mut state = LeaderState::<MockTypeConfig>::new(1, context.node_config.clone());
    let leader_term = state.current_term();
    simulate_quorum_ack(&mut state);
    assert!(state.is_lease_valid(), "precondition: lease must be valid");

    let (resp_tx, resp_rx) = oneshot::channel();
    let (internal_event_tx, mut internal_event_rx) = mpsc::unbounded_channel();
    let event = InboundEvent::ReceiveVoteRequest(
        VoteRequest {
            term: 999,
            candidate_id: 2,
            last_log_index: 0,
            last_log_term: 0,
        },
        resp_tx,
    );
    state.handle_inbound_event(event, &context, internal_event_tx).await.unwrap();

    assert!(
        internal_event_rx.try_recv().is_err(),
        "a leader with a valid lease must not step down on a higher-term VoteRequest"
    );
    let response = resp_rx.await.unwrap().unwrap();
    assert!(!response.vote_granted);
    assert_eq!(response.term, leader_term);
}

/// Higher-term AppendEntries → BecomeFollower event → become_follower() → lease revoked.
///
/// End-to-end pin for the path:
///   AppendEntries(term > current) → send_become_follower_event()
///   → Raft loop calls become_follower() → lease.revoke()
#[tokio::test]
async fn test_receive_higher_term_append_entries_revokes_lease() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let context = MockBuilder::new(graceful_rx)
        .with_db_path("/tmp/test_append_entries_revokes_lease")
        .build_context();

    let mut state = LeaderState::<MockTypeConfig>::new(1, context.node_config.clone());
    state.update_current_term(10);
    let lease = Arc::clone(&state.shared_state.read_lease);

    state.test_update_lease_timestamp();
    assert!(
        lease.is_valid(now_ms()),
        "precondition: lease must be valid"
    );

    let (resp_tx, _resp_rx) = oneshot::channel();
    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();
    let event = InboundEvent::AppendEntries(
        AppendEntriesRequest {
            term: 11, // higher than current term 10
            leader_id: 2,
            prev_log_index: 0,
            prev_log_term: 0,
            entries: vec![],
            leader_commit_index: 0,
        },
        vec![resp_tx],
    );
    let transition = state.handle_inbound_event(event, &context, internal_event_tx).await;
    assert!(transition.is_ok(), "{transition:?}");

    assert!(
        matches!(transition, Ok(Some(crate::RoleTransition::Follower { .. }))),
        "must ask the loop to become Follower, got {transition:?}"
    );

    // Simulate Raft loop processing BecomeFollower.
    let _ = state.become_follower().expect("become_follower must succeed");

    assert!(
        !lease.is_valid(now_ms()),
        "lease must be revoked after AppendEntries step-down"
    );
}

/// Rejecting a higher-term VoteRequest has no side effects on a leader with a valid lease.
///
/// Expected:
/// - Leader term unchanged: adopting 999 would make the leader reject its own followers' term-1
///   traffic and break a healthy cluster.
/// - The read lease is untouched, so LeaseRead keeps being served; revoking it here would punish
///   readers for a vote request the leader ignored.
#[tokio::test]
async fn test_vote_request_higher_term_with_valid_lease_leaves_term_and_lease_untouched() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let context = MockBuilder::new(graceful_rx)
        .with_db_path("/tmp/test_vote_request_valid_lease_untouched")
        .build_context();

    let mut state = LeaderState::<MockTypeConfig>::new(1, context.node_config.clone());
    let lease = Arc::clone(&state.shared_state.read_lease);
    let term_before = state.current_term();
    simulate_quorum_ack(&mut state);
    assert!(
        lease.is_valid(now_ms()),
        "precondition: lease must be valid"
    );

    let (resp_tx, _resp_rx) = oneshot::channel();
    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();
    let event = InboundEvent::ReceiveVoteRequest(
        VoteRequest {
            term: 999,
            candidate_id: 2,
            last_log_index: 0,
            last_log_term: 0,
        },
        resp_tx,
    );
    state.handle_inbound_event(event, &context, internal_event_tx).await.unwrap();

    assert_eq!(state.current_term(), term_before, "term must not change");
    assert!(lease.is_valid(now_ms()), "lease must stay valid");
}

/// A leader without a valid lease still steps down on a higher-term VoteRequest.
///
/// Expected:
/// - The guard is bounded by the lease: with no quorum acknowledgement in the window the leader may
///   really have lost leadership, so Raft's usual "higher term wins" applies.
/// - After the Raft loop runs `become_follower()`, the lease stays invalid.
#[tokio::test]
async fn test_receive_higher_term_vote_request_without_valid_lease_steps_down() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let context = MockBuilder::new(graceful_rx)
        .with_db_path("/tmp/test_vote_request_no_lease_steps_down")
        .build_context();

    let mut state = LeaderState::<MockTypeConfig>::new(1, context.node_config.clone());
    let lease = Arc::clone(&state.shared_state.read_lease);
    assert!(
        !lease.is_valid(now_ms()),
        "precondition: lease was never renewed, so it is invalid"
    );

    let (resp_tx, _resp_rx) = oneshot::channel();
    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();
    let event = InboundEvent::ReceiveVoteRequest(
        VoteRequest {
            term: 999,
            candidate_id: 2,
            last_log_index: 0,
            last_log_term: 0,
        },
        resp_tx,
    );
    let transition = state.handle_inbound_event(event, &context, internal_event_tx).await;
    assert!(transition.is_ok(), "{transition:?}");

    assert!(
        matches!(transition, Ok(Some(crate::RoleTransition::Follower { .. }))),
        "must ask the loop to become Follower, got {transition:?}"
    );

    let _ = state.become_follower().expect("become_follower must succeed");
    assert!(!lease.is_valid(now_ms()), "lease must stay invalid");
}

/// Stepping down on a higher-term VoteRequest adopts the new term and replays the request.
///
/// Expected (leader without a valid lease):
/// - The term becomes the candidate's term at the detection point.
/// - The VoteRequest is replayed to the new Follower role, which decides on the vote.
#[tokio::test]
async fn test_vote_request_higher_term_without_valid_lease_adopts_term_and_replays() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let context = MockBuilder::new(graceful_rx)
        .with_db_path("/tmp/test_vote_request_no_lease_replays")
        .build_context();

    let mut state = LeaderState::<MockTypeConfig>::new(1, context.node_config.clone());
    assert!(!state.is_lease_valid(), "precondition: lease invalid");

    let (resp_tx, _resp_rx) = oneshot::channel();
    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();
    let event = InboundEvent::ReceiveVoteRequest(
        VoteRequest {
            term: 999,
            candidate_id: 2,
            last_log_index: 0,
            last_log_term: 0,
        },
        resp_tx,
    );
    let transition = state.handle_inbound_event(event, &context, internal_event_tx).await;
    assert!(transition.is_ok(), "{transition:?}");

    assert_eq!(state.current_term(), 999, "term must be adopted");
    assert!(
        matches!(
            transition,
            Ok(Some(crate::RoleTransition::Follower {
                replay: Some(_),
                ..
            }))
        ),
        "must ask the loop to become Follower, got {transition:?}"
    );
}

/// Higher-term AppendEntries → lease revoked BEFORE Raft loop calls become_follower().
///
/// Same window-period contract as
/// test_vote_request_higher_term_lease_revoked_before_become_follower, for the AppendEntries
/// detection path.
#[tokio::test]
async fn test_append_entries_higher_term_lease_revoked_before_become_follower() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let context = MockBuilder::new(graceful_rx)
        .with_db_path("/tmp/test_append_entries_revokes_lease_early")
        .build_context();

    let mut state = LeaderState::<MockTypeConfig>::new(1, context.node_config.clone());
    state.update_current_term(10);
    let lease = Arc::clone(&state.shared_state.read_lease);

    state.test_update_lease_timestamp();
    assert!(
        lease.is_valid(now_ms()),
        "precondition: lease must be valid"
    );

    let (resp_tx, _resp_rx) = oneshot::channel();
    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();
    let event = InboundEvent::AppendEntries(
        AppendEntriesRequest {
            term: 11,
            leader_id: 2,
            prev_log_index: 0,
            prev_log_term: 0,
            entries: vec![],
            leader_commit_index: 0,
        },
        vec![resp_tx],
    );
    let transition = state.handle_inbound_event(event, &context, internal_event_tx).await;
    assert!(transition.is_ok(), "{transition:?}");

    assert!(
        matches!(transition, Ok(Some(crate::RoleTransition::Follower { .. }))),
        "must ask the loop to become Follower, got {transition:?}"
    );

    // become_follower() intentionally NOT called — pinning the window-period invariant.
    assert!(
        !lease.is_valid(now_ms()),
        "lease must be revoked at detection point, not waiting for become_follower() \
         — window-period fix required in handle_inbound_event AppendEntries branch"
    );
}

/// Higher-term AppendResult → lease revoked BEFORE Raft loop calls become_follower().
///
/// Same window-period contract for the handle_append_result detection path.
#[tokio::test]
async fn test_append_result_higher_term_lease_revoked_before_become_follower() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let context = MockBuilder::new(graceful_rx)
        .with_db_path("/tmp/test_append_result_revokes_lease_early")
        .build_context();

    let mut state = LeaderState::<MockTypeConfig>::new(1, context.node_config.clone());
    let lease = Arc::clone(&state.shared_state.read_lease);

    state.test_update_lease_timestamp();
    assert!(
        lease.is_valid(now_ms()),
        "precondition: lease must be valid"
    );

    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();
    let higher_term_response = AppendEntriesResponse {
        node_id: 2,
        term: 999,
        result: None,
    };
    let result = state
        .handle_append_result(2, Ok(higher_term_response), &context, &internal_event_tx)
        .await;
    let transition = &result;

    assert!(
        matches!(result, Ok(Some(crate::RoleTransition::Follower { .. }))),
        "a higher term must make the leader ask to become Follower, got {result:?}"
    );
    assert!(
        matches!(transition, Ok(Some(crate::RoleTransition::Follower { .. }))),
        "must ask the loop to become Follower, got {transition:?}"
    );

    // become_follower() intentionally NOT called — pinning the window-period invariant.
    assert!(
        !lease.is_valid(now_ms()),
        "lease must be revoked at detection point, not waiting for become_follower() \
         — window-period fix required in handle_append_result HigherTerm branch"
    );
}

/// Test: Leader persists hard_state when an AppendEntries response reveals a
/// higher term, BEFORE stepping down to Follower.
///
/// Scenario:
/// - Leader is at term=1, receives an AppendEntries response from a follower carrying a higher term
///   (999) — this is the response-side term check (distinct from the request-side ones already
///   covered in candidate/follower tests), flagged during review as previously uncovered by any
///   test.
///
/// Expected:
/// - `save_hard_state` is called exactly once with term=999.
/// - The call happens BEFORE `InternalEvent::BecomeFollower` is sent.
#[tokio::test]
async fn test_handle_append_result_higher_term_persists_hard_state_before_stepping_down() {
    let (_graceful_tx, graceful_rx) = watch::channel(());

    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();

    let mut raft_log = crate::MockRaftLog::new();
    raft_log
        .expect_save_hard_state()
        .withf(move |s| s.current_term == 999)
        .times(1)
        .returning(|_| Ok(()));

    let context = MockBuilder::new(graceful_rx)
        .with_db_path("/tmp/test_append_result_higher_term_persists_hard_state")
        .with_raft_log(raft_log)
        .build_context();

    let mut state = LeaderState::<MockTypeConfig>::new(1, context.node_config.clone());

    let higher_term_response = AppendEntriesResponse {
        node_id: 2,
        term: 999,
        result: None,
    };
    let result = state
        .handle_append_result(2, Ok(higher_term_response), &context, &internal_event_tx)
        .await;
    let transition = &result;

    assert!(
        matches!(result, Ok(Some(crate::RoleTransition::Follower { .. }))),
        "a higher term must make the leader ask to become Follower, got {result:?}"
    );
    assert!(
        matches!(transition, Ok(Some(crate::RoleTransition::Follower { .. }))),
        "must ask the loop to become Follower, got {transition:?}"
    );
    assert_eq!(state.current_term(), 999, "Term should update to 999");
}

/// Higher-term AppendResult → BecomeFollower event → become_follower() → lease revoked.
///
/// End-to-end pin for the path:
///   handle_append_result(response.term > current) → send_become_follower_event()
///   → Raft loop calls become_follower() → lease.revoke()
#[tokio::test]
async fn test_append_result_higher_term_revokes_lease() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let context = MockBuilder::new(graceful_rx)
        .with_db_path("/tmp/test_append_result_revokes_lease")
        .build_context();

    let mut state = LeaderState::<MockTypeConfig>::new(1, context.node_config.clone());
    let lease = Arc::clone(&state.shared_state.read_lease);

    state.test_update_lease_timestamp();
    assert!(
        lease.is_valid(now_ms()),
        "precondition: lease must be valid"
    );

    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();
    let higher_term_response = AppendEntriesResponse {
        node_id: 2,
        term: 999, // higher than leader term=1
        result: None,
    };
    let result = state
        .handle_append_result(2, Ok(higher_term_response), &context, &internal_event_tx)
        .await;
    let transition = &result;

    assert!(
        matches!(result, Ok(Some(crate::RoleTransition::Follower { .. }))),
        "a higher term must make the leader ask to become Follower, got {result:?}"
    );
    assert!(
        matches!(transition, Ok(Some(crate::RoleTransition::Follower { .. }))),
        "must ask the loop to become Follower, got {transition:?}"
    );

    // Simulate Raft loop processing BecomeFollower.
    let _ = state.become_follower().expect("become_follower must succeed");

    assert!(
        !lease.is_valid(now_ms()),
        "lease must be revoked after AppendResult step-down"
    );
}

/// A new leader is protected from a higher-term VoteRequest as soon as a quorum has
/// acknowledged it, even while the read lease is still withheld.
///
/// Scenario:
/// - Leader just elected: noop at index 101, state machine applied only up to 100.
/// - A quorum ACK arrives. The read lease stays withheld (readers fall back to the Raft loop), but
///   a quorum has just confirmed this leader.
/// - A node returning from a partition asks for a vote with term 999.
///
/// Expected:
/// - The vote request is rejected and the leader stays leader. "A quorum recently confirmed me" is
///   what makes a step-down pointless; it must not depend on the state machine catching up.
#[tokio::test]
async fn test_leader_before_noop_applied_still_rejects_higher_term_vote_request() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let context = MockBuilder::new(graceful_rx)
        .with_db_path("/tmp/test_vote_request_before_noop_applied")
        .build_context();

    let mut state = LeaderState::<MockTypeConfig>::new(1, context.node_config.clone());
    let lease = Arc::clone(&state.shared_state.read_lease);
    let leader_term = state.current_term();
    state.noop_log_id = Some(101);
    state.last_heartbeat_send_ts = now_ms();
    state.test_renew_lease_from_send_ts(60_000, 100);
    assert!(
        !lease.is_valid(now_ms()),
        "precondition: read lease withheld until the noop is applied"
    );

    let (resp_tx, resp_rx) = oneshot::channel();
    let (internal_event_tx, mut internal_event_rx) = mpsc::unbounded_channel();
    let event = InboundEvent::ReceiveVoteRequest(
        VoteRequest {
            term: 999,
            candidate_id: 2,
            last_log_index: 0,
            last_log_term: 0,
        },
        resp_tx,
    );
    state.handle_inbound_event(event, &context, internal_event_tx).await.unwrap();

    assert!(
        internal_event_rx.try_recv().is_err(),
        "a leader a quorum just acknowledged must not step down on a higher-term VoteRequest"
    );
    assert_eq!(state.current_term(), leader_term, "term must not change");
    let response = resp_rx.await.unwrap().unwrap();
    assert!(!response.vote_granted);
    assert_eq!(response.term, leader_term);
}

/// Once the quorum acknowledgement is older than the lease window, a higher-term
/// VoteRequest makes the leader step down again.
///
/// Expected:
/// - The protection is time-bounded: a leader nobody has confirmed recently may really have lost
///   leadership, so "higher term wins" applies.
#[tokio::test]
async fn test_leader_with_expired_quorum_ack_steps_down_on_higher_term_vote_request() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let context = MockBuilder::new(graceful_rx)
        .with_db_path("/tmp/test_vote_request_expired_quorum_ack")
        .build_context();

    let mut state = LeaderState::<MockTypeConfig>::new(1, context.node_config.clone());
    state.noop_log_id = Some(1);
    state.last_heartbeat_send_ts = now_ms();
    // 1 ms window, then let it pass.
    state.test_renew_lease_from_send_ts(1, 1);
    std::thread::sleep(std::time::Duration::from_millis(5));

    let (resp_tx, _resp_rx) = oneshot::channel();
    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();
    let event = InboundEvent::ReceiveVoteRequest(
        VoteRequest {
            term: 999,
            candidate_id: 2,
            last_log_index: 0,
            last_log_term: 0,
        },
        resp_tx,
    );
    let transition = state.handle_inbound_event(event, &context, internal_event_tx).await;
    assert!(transition.is_ok(), "{transition:?}");

    assert!(
        matches!(transition, Ok(Some(crate::RoleTransition::Follower { .. }))),
        "must ask the loop to become Follower, got {transition:?}"
    );
}

// ============================================================================
// PreVote requests received by a Leader
//
// The election handler decides (it is mocked here); the Leader's job is to tell it whether a
// quorum recently confirmed it, to forward the answer unchanged, and to change nothing: a
// PreVote never makes a leader step down, take a term, or persist anything.
// ============================================================================

/// An election mock that expects exactly one PreVote and records the `leader_active` it got.
fn pre_vote_election_mock(
    seen_leader_active: Arc<std::sync::atomic::AtomicBool>
) -> crate::MockElectionCore<MockTypeConfig> {
    let mut election_handler = crate::MockElectionCore::<MockTypeConfig>::new();
    election_handler.expect_handle_pre_vote_request().times(1).returning(
        move |_, current_term, _, leader_active| {
            seen_leader_active.store(leader_active, std::sync::atomic::Ordering::SeqCst);
            d_engine_proto::server::election::VoteResponse {
                term: current_term,
                vote_granted: !leader_active,
                last_log_index: 7,
                last_log_term: 3,
            }
        },
    );
    election_handler
}

/// Sends a PreVote (term 999) to the leader and returns what the handler was told, the
/// response, whether any internal event (e.g. BecomeFollower) was emitted, and the leader's
/// term afterwards.
async fn leader_pre_vote(
    state: &mut LeaderState<MockTypeConfig>,
    context: &crate::RaftContext<MockTypeConfig>,
) -> (d_engine_proto::server::election::VoteResponse, bool) {
    let (resp_tx, resp_rx) = oneshot::channel();
    let (internal_event_tx, mut internal_event_rx) = mpsc::unbounded_channel();
    state
        .handle_inbound_event(
            InboundEvent::ReceivePreVoteRequest(
                VoteRequest {
                    term: 999,
                    candidate_id: 2,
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
    let response = resp_rx.await.unwrap().unwrap();
    (response, internal_event_rx.try_recv().is_ok())
}

/// Test: a leader that no quorum has confirmed yet tells the handler no leader is active,
/// but still does not step down.
///
/// Expected:
/// - `leader_active == false`, the handler's answer is forwarded, no event is emitted, the term is
///   unchanged.
#[tokio::test]
async fn test_leader_pre_vote_without_quorum_ack_reports_inactive_and_does_not_step_down() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let seen = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let context = MockBuilder::new(graceful_rx)
        .with_db_path("/tmp/test_leader_pre_vote_no_ack")
        .with_election_handler(pre_vote_election_mock(Arc::clone(&seen)))
        .build_context();
    let mut state = LeaderState::<MockTypeConfig>::new(1, context.node_config.clone());
    let term_before = state.current_term();

    let (response, emitted_event) = leader_pre_vote(&mut state, &context).await;

    assert!(!seen.load(std::sync::atomic::Ordering::SeqCst));
    assert!(response.vote_granted);
    assert!(
        !emitted_event,
        "a PreVote must never make a leader step down"
    );
    assert_eq!(state.current_term(), term_before);
}

/// Test: a leader that a quorum just confirmed tells the handler a leader is active, so the
/// PreVote is denied, and does not step down.
#[tokio::test]
async fn test_leader_pre_vote_with_recent_quorum_ack_reports_active_leader() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let seen = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let context = MockBuilder::new(graceful_rx)
        .with_db_path("/tmp/test_leader_pre_vote_recent_ack")
        .with_election_handler(pre_vote_election_mock(Arc::clone(&seen)))
        .build_context();
    let mut state = LeaderState::<MockTypeConfig>::new(1, context.node_config.clone());
    simulate_quorum_ack(&mut state);
    let term_before = state.current_term();

    let (response, emitted_event) = leader_pre_vote(&mut state, &context).await;

    assert!(seen.load(std::sync::atomic::Ordering::SeqCst));
    assert!(!response.vote_granted);
    assert!(!emitted_event);
    assert_eq!(state.current_term(), term_before);
}

/// Test: before the noop is applied the read lease is withheld, but a quorum has confirmed the
/// leader, so a PreVote must still be reported as "leader active".
///
/// Expected:
/// - `leader_active == true`. The protection must not depend on the state machine catching up.
#[tokio::test]
async fn test_leader_pre_vote_before_noop_applied_still_reports_active_leader() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let seen = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let context = MockBuilder::new(graceful_rx)
        .with_db_path("/tmp/test_leader_pre_vote_before_noop_applied")
        .with_election_handler(pre_vote_election_mock(Arc::clone(&seen)))
        .build_context();
    let mut state = LeaderState::<MockTypeConfig>::new(1, context.node_config.clone());
    state.noop_log_id = Some(101);
    state.last_heartbeat_send_ts = now_ms();
    state.test_renew_lease_from_send_ts(60_000, 100);

    leader_pre_vote(&mut state, &context).await;

    assert!(seen.load(std::sync::atomic::Ordering::SeqCst));
}

/// Test: once the quorum acknowledgement is older than the lease window the leader no longer
/// reports itself active (the protection is time-bounded).
#[tokio::test]
async fn test_leader_pre_vote_with_expired_quorum_ack_reports_inactive() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let seen = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let context = MockBuilder::new(graceful_rx)
        .with_db_path("/tmp/test_leader_pre_vote_expired_ack")
        .with_election_handler(pre_vote_election_mock(Arc::clone(&seen)))
        .build_context();
    let mut state = LeaderState::<MockTypeConfig>::new(1, context.node_config.clone());
    state.noop_log_id = Some(1);
    state.last_heartbeat_send_ts = now_ms();
    state.test_renew_lease_from_send_ts(1, 1);
    std::thread::sleep(std::time::Duration::from_millis(5));

    leader_pre_vote(&mut state, &context).await;

    assert!(!seen.load(std::sync::atomic::Ordering::SeqCst));
}

/// A leader that has learned of a higher term must not send anything as that term's leader.
///
/// Story: A leads term 5. A follower's reply says term 6, so A adopts term 6 and asks to step
/// down. The Raft loop switches roles at once, so A's leader object never runs again. If some
/// future change let it run (here: its tick), it would stamp term 6 on AppendEntries and on any
/// buffered client write although A never won term 6, while another node may be winning it. A
/// debug build stops before anything is sent.
#[cfg(debug_assertions)]
#[tokio::test(start_paused = true)]
#[should_panic(expected = "acting after the node moved on")]
async fn test_leader_tick_after_higher_term_reply_does_not_replicate_in_the_new_term() {
    let (_graceful_tx, graceful_rx) = watch::channel(());

    let sent_terms = Arc::new(std::sync::Mutex::new(Vec::<u64>::new()));
    let recorder = Arc::clone(&sent_terms);
    let mut replication_handler = crate::MockReplicationCore::<MockTypeConfig>::new();
    replication_handler.expect_prepare_batch_requests().returning(
        move |_payloads, state_snapshot, _leader_snapshot, _metadata, _ctx, _gating| {
            recorder.lock().unwrap().push(state_snapshot.current_term);
            Ok(crate::PrepareResult::default())
        },
    );

    let mut raft_log = crate::MockRaftLog::new();
    raft_log.expect_last_entry_id().returning(|| 0);
    raft_log.expect_flush().returning(|| Ok(()));
    raft_log.expect_save_hard_state().returning(|_| Ok(()));

    let context = MockBuilder::new(graceful_rx)
        .with_db_path("/tmp/test_leader_tick_after_higher_term_reply")
        .with_raft_log(raft_log)
        .with_replication_handler(replication_handler)
        .build_context();

    let mut state = LeaderState::<MockTypeConfig>::new(1, context.node_config.clone());
    state.update_current_term(5);
    // A quorum answered just now, so the tick's CheckQuorum does not step down on its own.
    state.last_quorum_contact_ms = now_ms();

    // 1. A reply from term 6: the leader adopts term 6 and queues its step-down.
    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();
    let reply = AppendEntriesResponse {
        node_id: 2,
        term: 6,
        result: None,
    };
    let transition = state.handle_append_result(2, Ok(reply), &context, &internal_event_tx).await;
    assert_eq!(state.current_term(), 6, "precondition: term 6 adopted");
    assert!(
        matches!(transition, Ok(Some(crate::RoleTransition::Follower { .. }))),
        "precondition: the leader asked to step down, and the switch is not applied yet"
    );

    // 2. The leader object runs its tick before the switch is applied.
    tokio::time::advance(std::time::Duration::from_millis(
        context.node_config.raft.replication.rpc_append_entries_clock_in_ms + 1,
    ))
    .await;
    let _ = state.tick(&internal_event_tx, &context).await;
}

/// A CheckQuorum step-down revokes the read lease in the same tick that decides it.
///
/// The ReadActor runs on another task and checks the lease on its own. Between the tick that ends
/// leadership and the Raft loop applying the switch, it must already see the lease as invalid, or
/// it could serve a lease read from a node that has stopped leading.
#[tokio::test]
async fn test_check_quorum_step_down_revokes_lease_before_the_switch_is_applied() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    // CheckQuorum limit = 2 x election_timeout_max = 10 ms.
    let mut node_config = RaftNodeConfig::default();
    node_config.raft.replication.rpc_append_entries_clock_in_ms = 1;
    node_config.raft.election.election_timeout_min = 3;
    node_config.raft.election.election_timeout_max = 5;
    let context = MockBuilder::new(graceful_rx)
        .with_db_path("/tmp/test_check_quorum_step_down_revokes_lease")
        .with_node_config(node_config)
        .build_context();
    let mut state = LeaderState::<MockTypeConfig>::new(1, context.node_config.clone());
    let lease = Arc::clone(&state.shared_state.read_lease);
    state.test_update_lease_timestamp();
    assert!(
        lease.is_valid(now_ms()),
        "precondition: lease must be valid"
    );
    // No quorum answers for longer than the CheckQuorum limit; the lease (60 s) stays valid.
    std::thread::sleep(std::time::Duration::from_millis(20));
    assert!(
        lease.is_valid(now_ms()),
        "precondition: lease still valid after the silence"
    );

    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();
    let transition = state.tick(&internal_event_tx, &context).await.unwrap();

    assert!(
        matches!(transition, Some(crate::RoleTransition::Follower { .. })),
        "precondition: CheckQuorum must step down, got {transition:?}"
    );
    assert!(
        !lease.is_valid(now_ms()),
        "the lease must be revoked when the step-down is decided, not when it is applied"
    );
}

/// A leader whose noop does not commit in time steps down and revokes the read lease in the same
/// tick, for the same reason as the CheckQuorum step-down above.
#[tokio::test]
async fn test_noop_timeout_step_down_revokes_lease_before_the_switch_is_applied() {
    use crate::raft_role::leader_state::PostCommitAction;
    use crate::raft_role::leader_state::PostCommitEntry;

    let (_graceful_tx, graceful_rx) = watch::channel(());
    let context = MockBuilder::new(graceful_rx)
        .with_db_path("/tmp/test_noop_timeout_step_down_revokes_lease")
        .build_context();
    let mut state = LeaderState::<MockTypeConfig>::new(1, context.node_config.clone());
    let lease = Arc::clone(&state.shared_state.read_lease);
    state.test_update_lease_timestamp();
    assert!(
        lease.is_valid(now_ms()),
        "precondition: lease must be valid"
    );
    state.pending_commit_actions.insert(
        1,
        PostCommitEntry {
            deadline: tokio::time::Instant::now() - std::time::Duration::from_secs(1),
            action: PostCommitAction::LeaderNoop { term: 1 },
        },
    );

    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();
    let transition = state.tick(&internal_event_tx, &context).await.unwrap();

    assert!(
        matches!(transition, Some(crate::RoleTransition::Follower { .. })),
        "precondition: an expired noop must step down, got {transition:?}"
    );
    assert!(
        !lease.is_valid(now_ms()),
        "the lease must be revoked when the step-down is decided, not when it is applied"
    );
}

// ============================================================================
// A leader acts only in the term it won (#517)
//
// Every place where the leader acts as leader takes its term from the term it won, and checks
// that the node has not moved on. A stale leader cannot be reached in a running node (the role
// switch happens at once), so each test builds one directly: a leader of term 5 whose node is
// told term 6. Each place must stop a debug build before it acts.
// ============================================================================

/// A leader of term 5 whose node has already moved on to term 6.
fn stale_leader(context: &crate::RaftContext<MockTypeConfig>) -> LeaderState<MockTypeConfig> {
    let mut state = LeaderState::<MockTypeConfig>::new(1, context.node_config.clone());
    state.update_current_term(5);
    state.shared_state_mut().update_current_term(6);
    state
}

/// Starting the noop would write a term-6 entry from a leader of term 5.
#[cfg(debug_assertions)]
#[tokio::test]
#[should_panic(expected = "acting after the node moved on")]
async fn test_stale_leader_does_not_start_a_noop() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let context = MockBuilder::new(graceful_rx)
        .with_db_path("/tmp/test_stale_leader_does_not_start_a_noop")
        .build_context();
    let mut state = stale_leader(&context);
    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();

    let _ = state.initiate_noop_commit(&context, &internal_event_tx).await;
}

/// Renewing the read lease would let a leader of term 5 serve lease reads in term 6.
#[cfg(debug_assertions)]
#[tokio::test]
#[should_panic(expected = "acting after the node moved on")]
async fn test_stale_leader_does_not_renew_its_read_lease() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let context = MockBuilder::new(graceful_rx)
        .with_db_path("/tmp/test_stale_leader_does_not_renew_its_read_lease")
        .build_context();
    let mut state = stale_leader(&context);
    // The noop is applied, so the renewal is not skipped before it reaches the lease.
    state.noop_log_id = Some(1);

    state.update_lease_timestamp(now_ms(), 60_000, 1);
}

/// Handling a replication reply would count an acknowledgement for a term this leader never led.
#[cfg(debug_assertions)]
#[tokio::test]
#[should_panic(expected = "acting after the node moved on")]
async fn test_stale_leader_does_not_handle_a_replication_reply() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let context = MockBuilder::new(graceful_rx)
        .with_db_path("/tmp/test_stale_leader_does_not_handle_a_replication_reply")
        .build_context();
    let mut state = stale_leader(&context);
    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();
    let reply = AppendEntriesResponse {
        node_id: 2,
        term: 6,
        result: None,
    };

    let _ = state.handle_append_result(2, Ok(reply), &context, &internal_event_tx).await;
}

/// The node's term going back below the term its leader won means the saved term is wrong. This
/// is checked in every build, not only in debug builds: acting on a term that went back could
/// repeat a term already used.
#[tokio::test]
#[should_panic(expected = "term went back")]
async fn test_leader_stops_when_the_term_goes_back() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let context = MockBuilder::new(graceful_rx)
        .with_db_path("/tmp/test_leader_stops_when_the_term_goes_back")
        .build_context();
    let mut state = LeaderState::<MockTypeConfig>::new(1, context.node_config.clone());
    state.update_current_term(5);
    state.shared_state_mut().update_current_term(4);
    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();

    let _ = state.initiate_noop_commit(&context, &internal_event_tx).await;
}

// ---- The lease is revoked the moment a higher term is seen ----------------------------------
//
// Leader A (term 10) holds a valid read lease. A message shows that a term-11 leader exists.
// A must stop serving lease reads at once, before it saves term 11: the save is a disk write
// that can be slow, and while it runs another thread could still answer reads from the old
// lease. If the save fails the node stops, but the lease must already be gone.
// Each test makes the save fail, so it can only pass if the lease was revoked before the save.

/// A leader whose save of the new term fails, with a valid read lease.
fn leader_whose_term_save_fails(
    db_path: &str
) -> (
    LeaderState<MockTypeConfig>,
    crate::RaftContext<MockTypeConfig>,
    Arc<crate::ReadLease>,
) {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft_log = crate::MockRaftLog::new();
    raft_log.expect_save_hard_state().returning(|_| {
        Err(crate::StorageError::IoError(std::io::Error::other("disk full")).into())
    });
    let context = MockBuilder::new(graceful_rx)
        .with_db_path(db_path)
        .with_raft_log(raft_log)
        .build_context();
    let mut state = LeaderState::<MockTypeConfig>::new(1, context.node_config.clone());
    state.update_current_term(10);
    state.test_update_lease_timestamp();
    let lease = Arc::clone(&state.shared_state.read_lease);
    assert!(
        lease.is_valid(now_ms()),
        "precondition: lease must be valid"
    );
    (state, context, lease)
}

fn assert_save_failed_and_lease_revoked(
    result: &crate::Result<Option<crate::RoleTransition>>,
    lease: &crate::ReadLease,
    path: &str,
) {
    assert!(
        result.is_err(),
        "precondition: saving the new term fails on {path}, got {result:?}"
    );
    assert!(
        !lease.is_valid(now_ms()),
        "the read lease must be revoked before the new term is saved ({path})"
    );
}

#[tokio::test]
async fn test_higher_term_vote_request_revokes_lease_even_when_saving_the_term_fails() {
    let (mut state, context, lease) =
        leader_whose_term_save_fails("/tmp/test_vote_request_revokes_lease_before_save");
    let (resp_tx, _resp_rx) = oneshot::channel();
    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();
    let event = InboundEvent::ReceiveVoteRequest(
        VoteRequest {
            term: 11,
            candidate_id: 2,
            last_log_index: 0,
            last_log_term: 0,
        },
        resp_tx,
    );

    let result = state.handle_inbound_event(event, &context, internal_event_tx).await;

    assert_save_failed_and_lease_revoked(&result, &lease, "a higher-term vote request");
}

#[tokio::test]
async fn test_higher_term_append_entries_revokes_lease_even_when_saving_the_term_fails() {
    let (mut state, context, lease) =
        leader_whose_term_save_fails("/tmp/test_append_entries_revokes_lease_before_save");
    let (resp_tx, _resp_rx) = oneshot::channel();
    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();
    let event = InboundEvent::AppendEntries(
        AppendEntriesRequest {
            term: 11,
            leader_id: 2,
            prev_log_index: 0,
            prev_log_term: 0,
            entries: vec![],
            leader_commit_index: 0,
        },
        vec![resp_tx],
    );

    let result = state.handle_inbound_event(event, &context, internal_event_tx).await;

    assert_save_failed_and_lease_revoked(&result, &lease, "a higher-term AppendEntries");
}

#[tokio::test]
async fn test_higher_term_reply_revokes_lease_even_when_saving_the_term_fails() {
    let (mut state, context, lease) =
        leader_whose_term_save_fails("/tmp/test_reply_revokes_lease_before_save");
    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();
    let reply = AppendEntriesResponse {
        node_id: 2,
        term: 11,
        result: None,
    };

    let result = state.handle_append_result(2, Ok(reply), &context, &internal_event_tx).await;

    assert_save_failed_and_lease_revoked(&result, &lease, "a reply with a higher term");
}

#[tokio::test]
async fn test_higher_term_result_revokes_lease_even_when_saving_the_term_fails() {
    let (mut state, context, lease) =
        leader_whose_term_save_fails("/tmp/test_higher_term_result_revokes_lease_before_save");
    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();
    // The reply is stamped with the leader's own term 10, but its result reports term 11, so it
    // takes the HigherTerm branch rather than the higher-reply-term check before it.
    let reply = AppendEntriesResponse {
        node_id: 2,
        term: 10,
        result: Some(
            d_engine_proto::server::replication::append_entries_response::Result::HigherTerm(11),
        ),
    };

    let result = state.handle_append_result(2, Ok(reply), &context, &internal_event_tx).await;

    assert_save_failed_and_lease_revoked(&result, &lease, "a HigherTerm result");
}
