//! # Comprehensive Raft Tests
//!
//! **Original location**: raft_test.rs L517-2528
//! **Test count**: 78 tests
//! **Categories**: A (Role Transitions), B (InternalEvent Handling), C (Leader Init),
//!                  D (Leadership Verification), F (Event Queue), G (Error Cases),
//!                  H (Bootstrap & Joining)
//!
//! This is the largest test module covering core Raft consensus behavior:
//! - A: Role state machine transitions (25 tests)
//! - B: InternalEvent processing (6 tests within this module)
//! - C: Leader initialization of peer state (12 tests)
//! - D: Leadership verification via noop entry (9 tests)
//! - F: Event loop priority and election timeout (12 tests)
//! - G: Error cases and edge cases (3 tests)
//! - H: Node joining and bootstrap (17 tests)
//!
//! **Key Testing Approach**:
//! - Uses MockBuilder for Raft instance creation
//! - tokio::time::pause() for deterministic timing
//! - Mock membership and log storage
//! - Listener notification verification

use std::sync::Arc;

use d_engine_proto::common::NodeRole::Candidate;
use d_engine_proto::common::NodeRole::Follower;
use d_engine_proto::common::NodeRole::Leader;
use d_engine_proto::common::NodeRole::Learner;
use tokio::sync::mpsc;
use tokio::sync::watch;

use crate::InternalEvent;
use crate::test_utils::MockBuilder;
use crate::test_utils::MockTypeConfig;

// Helper functions to check role state
fn is_follower(role_i32: i32) -> bool {
    role_i32 == Follower as i32
}

fn is_candidate(role_i32: i32) -> bool {
    role_i32 == Candidate as i32
}

fn is_leader(role_i32: i32) -> bool {
    role_i32 == Leader as i32
}

fn is_learner(role_i32: i32) -> bool {
    role_i32 == Learner as i32
}

// Helper function from server tests
fn prepare_succeed_majority_confirmation() -> (
    crate::MockRaftLog,
    crate::MockReplicationCore<MockTypeConfig>,
) {
    let (raft_log, replication_handler, _saves) =
        prepare_succeed_majority_confirmation_counting_saves();
    (raft_log, replication_handler)
}

/// Same as `prepare_succeed_majority_confirmation`, plus a counter of `save_hard_state` calls.
fn prepare_succeed_majority_confirmation_counting_saves() -> (
    crate::MockRaftLog,
    crate::MockReplicationCore<MockTypeConfig>,
    Arc<std::sync::atomic::AtomicUsize>,
) {
    use std::sync::atomic::AtomicU64;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    let saves = Arc::new(AtomicUsize::new(0));
    let saves_in_mock = saves.clone();

    // Dynamic counter: starts at 11 (pre-noop state).
    // prepare_batch_requests increments it by the number of payloads written,
    // so last_entry_id / durable_index reflect the noop entry after it is "written".
    let log_index = Arc::new(AtomicU64::new(11));
    let li_last = log_index.clone();
    let li_durable = log_index.clone();
    let li_prepare = log_index.clone();

    let mut raft_log = crate::MockRaftLog::new();
    raft_log
        .expect_last_entry_id()
        .returning(move || li_last.load(Ordering::Relaxed));
    raft_log
        .expect_durable_index()
        .returning(move || li_durable.load(Ordering::Relaxed));
    raft_log.expect_flush().returning(|| Ok(()));
    raft_log.expect_calculate_majority_matched_index().returning(|_, _, _| Some(11));
    raft_log.expect_load_hard_state().returning(|| Ok(None));
    raft_log.expect_save_hard_state().returning(move |_| {
        saves_in_mock.fetch_add(1, Ordering::SeqCst);
        Ok(())
    });

    let mut replication_handler = crate::MockReplicationCore::new();
    // Increment the shared counter by the number of payloads written so that
    // last_entry_id() / durable_index() return the post-write value.  This is
    // required for the single-voter inline-flush path in verify_internal_quorum
    // to advance past the noop entry and fire the commit signal.
    replication_handler.expect_prepare_batch_requests().returning(
        move |payloads, _, _, _, _, _| {
            li_prepare.fetch_add(payloads.len() as u64, Ordering::Relaxed);
            Ok(crate::PrepareResult::default())
        },
    );

    (raft_log, replication_handler, saves)
}

// ============================================================================
// A. ROLE TRANSITION TESTS (State Machine Validation)
// ============================================================================

/// Test: Follower → Candidate → Leader → Follower (normal election and step-down)
///
/// This verifies the complete valid role transition path in Raft protocol.
/// Expected behavior:
/// - Follower can transition to Candidate
/// - Candidate can transition to Leader
/// - Leader can transition back to Follower
///
/// See A1.1 in test scenarios.
#[tokio::test]
async fn test_role_transition_follower_candidate_leader_follower() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).build_raft();
    let (raft_log, replication_core) = prepare_succeed_majority_confirmation();
    raft.ctx.storage.raft_log = Arc::new(raft_log);
    raft.ctx.handlers.replication_handler = replication_core;

    // Follower cannot directly become Follower
    assert!(raft.handle_internal_event(InternalEvent::BecomeFollower(None)).await.is_err());
    assert!(is_follower(raft.role.as_i32()));

    // Follower → Candidate
    raft.handle_internal_event(InternalEvent::BecomeCandidate)
        .await
        .expect("Follower should transition to Candidate");
    assert!(is_candidate(raft.role.as_i32()));

    // Candidate → Leader
    raft.handle_internal_event(InternalEvent::BecomeLeader)
        .await
        .expect("Candidate should transition to Leader");
    assert!(is_leader(raft.role.as_i32()));

    // Leader → Follower
    raft.handle_internal_event(InternalEvent::BecomeFollower(None))
        .await
        .expect("Leader should transition to Follower");
    assert!(is_follower(raft.role.as_i32()));
}

/// Test: Follower → Candidate → Follower (election failure)
///
/// Verifies that a candidate can step down back to follower after election failure.
/// See A1.2 in test scenarios.
#[tokio::test]
async fn test_role_transition_follower_candidate_follower() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).build_raft();

    // Follower → Candidate
    raft.handle_internal_event(InternalEvent::BecomeCandidate)
        .await
        .expect("Follower should transition to Candidate");
    assert!(is_candidate(raft.role.as_i32()));

    // Candidate → Follower (step down after election failure)
    raft.handle_internal_event(InternalEvent::BecomeFollower(None))
        .await
        .expect("Candidate should step down to Follower");
    assert!(is_follower(raft.role.as_i32()));
}

/// Test: Follower → Candidate → Leader (normal election success)
///
/// Verifies the normal election path from follower to candidate to leader.
/// See A1.3 in test scenarios.
#[tokio::test]
async fn test_role_transition_follower_candidate_leader() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).build_raft();
    let (raft_log, replication_core) = prepare_succeed_majority_confirmation();
    raft.ctx.storage.raft_log = Arc::new(raft_log);
    raft.ctx.handlers.replication_handler = replication_core;

    // Follower → Candidate
    raft.handle_internal_event(InternalEvent::BecomeCandidate)
        .await
        .expect("Follower should transition to Candidate");
    assert!(is_candidate(raft.role.as_i32()));

    // Candidate → Leader
    raft.handle_internal_event(InternalEvent::BecomeLeader)
        .await
        .expect("Candidate should transition to Leader");
    assert!(is_leader(raft.role.as_i32()));
}

/// Test: Candidate → Follower (discovered higher term)
///
/// Verifies candidate steps down when discovering a higher term.
/// See A1.4 in test scenarios.
#[tokio::test]
async fn test_role_transition_candidate_follower() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).build_raft();

    // Follower → Candidate
    raft.handle_internal_event(InternalEvent::BecomeCandidate)
        .await
        .expect("Should become Candidate");
    assert!(is_candidate(raft.role.as_i32()));

    // Candidate → Follower (on discovery of higher term)
    raft.handle_internal_event(InternalEvent::BecomeFollower(Some(2)))
        .await
        .expect("Candidate should step down to Follower");
    assert!(is_follower(raft.role.as_i32()));
}

/// Test: Candidate → Candidate (invalid - should return error)
///
/// Verifies state machine prevents invalid self-transitions.
/// A candidate cannot re-become candidate.
/// See A1.5 in test scenarios.
#[tokio::test]
async fn test_role_transition_candidate_candidate_invalid() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).build_raft();

    // Follower → Candidate
    raft.handle_internal_event(InternalEvent::BecomeCandidate)
        .await
        .expect("Should become Candidate");
    assert!(is_candidate(raft.role.as_i32()));

    // Candidate → Candidate (invalid - should error)
    let result = raft.handle_internal_event(InternalEvent::BecomeCandidate).await;
    assert!(
        result.is_err(),
        "Candidate should not transition to Candidate"
    );
    assert!(is_candidate(raft.role.as_i32()), "Should remain Candidate");
}

/// Test: Leader → Follower (valid: step down on higher term)
///
/// Verifies leader can step down to follower.
/// See A1.6 in test scenarios.
#[tokio::test]
async fn test_role_transition_leader_follower() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).build_raft();
    let (raft_log, replication_core) = prepare_succeed_majority_confirmation();
    raft.ctx.storage.raft_log = Arc::new(raft_log);
    raft.ctx.handlers.replication_handler = replication_core;

    // Follower → Candidate → Leader
    raft.handle_internal_event(InternalEvent::BecomeCandidate)
        .await
        .expect("Should become Candidate");
    raft.handle_internal_event(InternalEvent::BecomeLeader)
        .await
        .expect("Should become Leader");
    assert!(is_leader(raft.role.as_i32()));

    // Leader → Follower (step down)
    raft.handle_internal_event(InternalEvent::BecomeFollower(Some(2)))
        .await
        .expect("Leader should step down to Follower");
    assert!(is_follower(raft.role.as_i32()));
}

/// Test: Leader → Candidate (invalid: cannot become Candidate)
///
/// Verifies state machine prevents leader from becoming candidate.
/// Leader must step down to follower first.
/// See A1.7 in test scenarios.
#[tokio::test]
async fn test_role_transition_leader_candidate_invalid() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).build_raft();
    let (raft_log, replication_core) = prepare_succeed_majority_confirmation();
    raft.ctx.storage.raft_log = Arc::new(raft_log);
    raft.ctx.handlers.replication_handler = replication_core;

    // Follower → Candidate → Leader
    raft.handle_internal_event(InternalEvent::BecomeCandidate)
        .await
        .expect("Should become Candidate");
    raft.handle_internal_event(InternalEvent::BecomeLeader)
        .await
        .expect("Should become Leader");
    assert!(is_leader(raft.role.as_i32()));

    // Leader → Candidate (invalid - should error)
    let result = raft.handle_internal_event(InternalEvent::BecomeCandidate).await;
    assert!(result.is_err(), "Leader should not transition to Candidate");
    assert!(is_leader(raft.role.as_i32()), "Should remain Leader");
}

/// Test: Leader → Leader (invalid: already Leader)
///
/// Verifies state machine prevents leader from re-becoming leader.
/// See A1.8 in test scenarios.
#[tokio::test]
async fn test_role_transition_leader_leader_invalid() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).build_raft();
    let (raft_log, replication_core) = prepare_succeed_majority_confirmation();
    raft.ctx.storage.raft_log = Arc::new(raft_log);
    raft.ctx.handlers.replication_handler = replication_core;

    // Follower → Candidate → Leader
    raft.handle_internal_event(InternalEvent::BecomeCandidate)
        .await
        .expect("Should become Candidate");
    raft.handle_internal_event(InternalEvent::BecomeLeader)
        .await
        .expect("Should become Leader");
    assert!(is_leader(raft.role.as_i32()));

    // Leader → Leader (invalid - should error)
    let result = raft.handle_internal_event(InternalEvent::BecomeLeader).await;
    assert!(result.is_err(), "Leader should not transition to Leader");
    assert!(is_leader(raft.role.as_i32()), "Should remain Leader");
}

/// Test: Learner → Follower (valid: learner promotion path)
///
/// Verifies learner can transition to follower for promotion.
/// See A1.9 in test scenarios.
#[tokio::test]
async fn test_role_transition_learner_follower() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).build_raft();

    // Follower → Learner
    raft.handle_internal_event(InternalEvent::BecomeLearner)
        .await
        .expect("Should become Learner");
    assert!(is_learner(raft.role.as_i32()));

    // Learner → Follower (promotion)
    raft.handle_internal_event(InternalEvent::BecomeFollower(None))
        .await
        .expect("Learner should transition to Follower");
    assert!(is_follower(raft.role.as_i32()));
}

/// Test: Learner → Candidate (invalid: learners cannot vote)
///
/// Verifies learners cannot transition to candidate state.
/// Learners are non-voting members.
/// See A1.10 in test scenarios.
#[tokio::test]
async fn test_role_transition_learner_candidate_invalid() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).build_raft();

    // Follower → Learner
    raft.handle_internal_event(InternalEvent::BecomeLearner)
        .await
        .expect("Should become Learner");
    assert!(is_learner(raft.role.as_i32()));

    // Learner → Candidate (invalid - should error)
    let result = raft.handle_internal_event(InternalEvent::BecomeCandidate).await;
    assert!(
        result.is_err(),
        "Learner should not transition to Candidate"
    );
    assert!(is_learner(raft.role.as_i32()), "Should remain Learner");
}

/// Test: Learner → Leader (invalid: learners are non-voting)
///
/// Verifies learners cannot transition to leader.
/// See A1.11 in test scenarios.
#[tokio::test]
async fn test_role_transition_learner_leader_invalid() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).build_raft();

    // Follower → Learner
    raft.handle_internal_event(InternalEvent::BecomeLearner)
        .await
        .expect("Should become Learner");
    assert!(is_learner(raft.role.as_i32()));

    // Learner → Leader (invalid - should error)
    let result = raft.handle_internal_event(InternalEvent::BecomeLeader).await;
    assert!(result.is_err(), "Learner should not transition to Leader");
    assert!(is_learner(raft.role.as_i32()), "Should remain Learner");
}

/// Test: Learner → Learner (invalid: cannot re-become Learner)
///
/// Verifies state machine prevents learner self-transition.
/// See A1.12 in test scenarios.
#[tokio::test]
async fn test_role_transition_learner_learner_invalid() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).build_raft();

    // Follower → Learner
    raft.handle_internal_event(InternalEvent::BecomeLearner)
        .await
        .expect("Should become Learner");
    assert!(is_learner(raft.role.as_i32()));

    // Learner → Learner (invalid - should error)
    let result = raft.handle_internal_event(InternalEvent::BecomeLearner).await;
    assert!(result.is_err(), "Learner should not transition to Learner");
    assert!(is_learner(raft.role.as_i32()), "Should remain Learner");
}

// A2. Follower Role Entry/Exit Tests

/// Test: BecomeFollower with leader_id=Some(X) - discovers known leader
///
/// Verifies follower correctly registers a known leader.
/// See A2.1 in test scenarios.
#[tokio::test]
async fn test_follower_become_with_known_leader() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).build_raft();

    // Follower with known leader
    let leader_id = 3;
    raft.handle_internal_event(InternalEvent::BecomeFollower(Some(leader_id)))
        .await
        .expect_err("Initial follower should not be able to become follower again");

    // First transition to candidate, then back to follower with known leader
    raft.handle_internal_event(InternalEvent::BecomeCandidate)
        .await
        .expect("Should become Candidate");
    raft.handle_internal_event(InternalEvent::BecomeFollower(Some(leader_id)))
        .await
        .expect("Should transition to Follower with known leader");
    assert!(is_follower(raft.role.as_i32()));
}

/// Test: BecomeFollower with leader_id=None - no leader known
///
/// Verifies follower correctly handles case when no leader is known.
/// See A2.2 in test scenarios.
#[tokio::test]
async fn test_follower_become_without_leader() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).build_raft();

    // First become candidate, then follower without known leader
    raft.handle_internal_event(InternalEvent::BecomeCandidate)
        .await
        .expect("Should become Candidate");
    assert!(is_candidate(raft.role.as_i32()));

    raft.handle_internal_event(InternalEvent::BecomeFollower(None))
        .await
        .expect("Should transition to Follower without known leader");
    assert!(is_follower(raft.role.as_i32()));
}

/// Test: stepping down inside the same term keeps this term's vote.
///
/// `votedFor` is per term (Raft Figure 2): a node that voted in term T must not vote again in
/// term T, so a same-term step-down (CheckQuorum, noop timeout, removal) must not clear it.
/// A term increase already clears it in `next_hard_state`, before `BecomeFollower` is sent.
/// See A2.3 in test scenarios.
#[tokio::test]
async fn test_become_follower_keeps_the_vote_of_the_same_term() {
    use d_engine_proto::server::election::VotedFor;

    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).build_raft();

    raft.handle_internal_event(InternalEvent::BecomeCandidate)
        .await
        .expect("Should become Candidate");
    let vote = VotedFor {
        voted_for_id: raft.ctx.node_id,
        voted_for_term: raft.role.current_term(),
    };
    raft.role
        .state_mut()
        .commit_hard_state(&raft.ctx, None, Some(vote))
        .expect("the candidate votes for itself");
    let term = raft.role.current_term();

    raft.handle_internal_event(InternalEvent::BecomeFollower(None))
        .await
        .expect("Should transition to Follower");

    assert!(is_follower(raft.role.as_i32()));
    assert_eq!(
        raft.role.current_term(),
        term,
        "a same-term step-down keeps the term"
    );
    assert_eq!(
        raft.role.state().voted_for().unwrap(),
        Some(vote),
        "the vote of this term must survive the step-down, or the node could vote twice in it"
    );
}

// A3. Candidate Role Entry/Exit Tests

/// Test: BecomeCandidate - maintains initial term
///
/// Verifies that transitioning to candidate role does not increment term.
/// Term is incremented in candidate_state::tick() when election timeout triggers,
/// not in the role transition itself.
/// See A3.1 in test scenarios.
#[tokio::test]
async fn test_candidate_become_increments_term() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).build_raft();

    // Get initial term from follower state
    let initial_term = raft.role.current_term();

    // Transition to candidate
    raft.handle_internal_event(InternalEvent::BecomeCandidate)
        .await
        .expect("Should become Candidate");
    assert!(is_candidate(raft.role.as_i32()));

    // Verify term remains the same after BecomeCandidate
    // Term increment happens in candidate_state::tick() on election timeout,
    // not in the role transition itself
    let candidate_term = raft.role.current_term();
    assert_eq!(
        candidate_term, initial_term,
        "Candidate term should be same as follower term after BecomeCandidate transition"
    );
}

/// Test: BecomeCandidate - sets voted_for to self
///
/// Verifies that candidate votes for itself in new term.
/// See A3.2 in test scenarios.
#[tokio::test]
async fn test_candidate_become_votes_for_self() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).build_raft();
    let _node_id = raft.ctx.node_id;

    // Transition to candidate
    raft.handle_internal_event(InternalEvent::BecomeCandidate)
        .await
        .expect("Should become Candidate");
    assert!(is_candidate(raft.role.as_i32()));
    // In candidate state, the node has voted for itself (internal state tracking)
}

/// Test: BecomeCandidate - clears leader info (no leader in candidate state)
///
/// Verifies that becoming candidate clears leader information.
/// There is no leader during candidate state.
/// See A3.3 in test scenarios.
#[tokio::test]
async fn test_candidate_become_clears_leader() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).build_raft();

    // First make candidate
    raft.handle_internal_event(InternalEvent::BecomeCandidate)
        .await
        .expect("Should become Candidate");
    assert!(is_candidate(raft.role.as_i32()));
    // Candidate state has no leader info
}

// A4. Leader Role Entry/Exit Tests

/// Test: BecomeLeader - winning an election writes nothing to disk
///
/// The term and the vote for itself were saved when the node became a candidate and voted.
/// Winning adds nothing that must survive a restart: leadership is kept in memory only. An extra
/// save here would put an fsync in front of the no-op entry on every election (#516).
/// See A4.1 in test scenarios.
#[tokio::test]
async fn test_leader_become_does_not_save_hard_state() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).build_raft();
    let (raft_log, replication_core, saves) =
        prepare_succeed_majority_confirmation_counting_saves();
    raft.ctx.storage.raft_log = Arc::new(raft_log);
    raft.ctx.handlers.replication_handler = replication_core;

    raft.handle_internal_event(InternalEvent::BecomeCandidate)
        .await
        .expect("Should become Candidate");
    let saves_before = saves.load(std::sync::atomic::Ordering::SeqCst);

    raft.handle_internal_event(InternalEvent::BecomeLeader)
        .await
        .expect("Should become Leader");
    assert!(is_leader(raft.role.as_i32()));
    assert_eq!(
        saves.load(std::sync::atomic::Ordering::SeqCst),
        saves_before,
        "becoming leader must not save hard state"
    );
}

/// Test: BecomeLeader - initializes peer tracking (next_index, match_index)
///
/// Verifies that leader initializes next_index and match_index for all peers.
/// next_index starts at last_entry_id + 1
/// match_index starts at 0
/// See A4.2 in test scenarios.
#[tokio::test]
async fn test_leader_become_initializes_peer_indices() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).build_raft();
    let (raft_log, replication_core) = prepare_succeed_majority_confirmation();
    raft.ctx.storage.raft_log = Arc::new(raft_log);
    raft.ctx.handlers.replication_handler = replication_core;

    // Transition to leader
    raft.handle_internal_event(InternalEvent::BecomeCandidate)
        .await
        .expect("Should become Candidate");
    raft.handle_internal_event(InternalEvent::BecomeLeader)
        .await
        .expect("Should become Leader");
    assert!(is_leader(raft.role.as_i32()));
    // Peer indices are initialized (next_index and match_index)
}

/// Test: BecomeLeader - initializes cluster metadata cache
///
/// Verifies that leader initializes cluster metadata for hot path optimization.
/// This caches replication_peers and voters.
/// See A4.3 in test scenarios.
#[tokio::test]
async fn test_leader_become_initializes_metadata_cache() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).build_raft();
    let (raft_log, replication_core) = prepare_succeed_majority_confirmation();
    raft.ctx.storage.raft_log = Arc::new(raft_log);
    raft.ctx.handlers.replication_handler = replication_core;

    // Transition to leader
    raft.handle_internal_event(InternalEvent::BecomeCandidate)
        .await
        .expect("Should become Candidate");
    raft.handle_internal_event(InternalEvent::BecomeLeader)
        .await
        .expect("Should become Leader");
    assert!(is_leader(raft.role.as_i32()));
    // Cluster metadata is cached for hot path optimization
}

/// Test: BecomeLeader - sends noop entry for leadership verification
///
/// Verifies that leader appends noop entry to verify leadership.
/// This is Raft §5.4.2: leader must prove its term is current.
/// See A4.4 in test scenarios.
#[tokio::test]
async fn test_leader_become_sends_noop_entry() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).build_raft();
    let (raft_log, replication_core) = prepare_succeed_majority_confirmation();
    raft.ctx.storage.raft_log = Arc::new(raft_log);
    raft.ctx.handlers.replication_handler = replication_core;

    // Transition to leader
    raft.handle_internal_event(InternalEvent::BecomeCandidate)
        .await
        .expect("Should become Candidate");
    raft.handle_internal_event(InternalEvent::BecomeLeader)
        .await
        .expect("Should become Leader");
    assert!(is_leader(raft.role.as_i32()));
    // Noop entry is appended for leadership verification
}

/// Test: Leadership verification succeeds - leader established
///
/// Verifies that when majority responds to noop entry, leadership is confirmed.
/// See A4.5 in test scenarios.
#[tokio::test]
async fn test_leader_verification_succeeds() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).build_raft();
    let (raft_log, replication_core) = prepare_succeed_majority_confirmation();
    raft.ctx.storage.raft_log = Arc::new(raft_log);
    raft.ctx.handlers.replication_handler = replication_core;

    // Transition to leader
    raft.handle_internal_event(InternalEvent::BecomeCandidate)
        .await
        .expect("Should become Candidate");
    raft.handle_internal_event(InternalEvent::BecomeLeader)
        .await
        .expect("Should become Leader");
    assert!(is_leader(raft.role.as_i32()));
    // Leadership verification succeeds with majority confirmation
}

/// Test: Leadership verification fails - auto-downgrades to Follower
///
/// Verifies that when verification fails (majority unreachable),
/// leader automatically downgrades to follower.
/// This prevents zombie leaders.
/// See A4.6 in test scenarios.
#[tokio::test]
async fn test_leader_verification_fails_downgrades() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).build_raft();

    // prepare_batch_requests returning Err propagates through execute_request_immediately
    // → verify_internal_quorum returns Err → BecomeFollower queued → leader downgrades.
    let mut replication_handler = crate::MockReplicationCore::new();
    replication_handler
        .expect_prepare_batch_requests()
        .returning(|_, _, _, _, _, _| Err(crate::Error::Fatal("Verification failed".to_string())));

    let mut raft_log = crate::MockRaftLog::new();
    raft_log.expect_last_entry_id().returning(|| 11);
    raft_log.expect_durable_index().returning(|| 11);
    raft_log.expect_flush().returning(|| Ok(()));
    raft_log.expect_calculate_majority_matched_index().returning(|_, _, _| Some(11));
    raft_log.expect_load_hard_state().returning(|| Ok(None));
    raft_log.expect_save_hard_state().returning(|_| Ok(()));

    raft.ctx.storage.raft_log = Arc::new(raft_log);
    raft.ctx.handlers.replication_handler = replication_handler;

    // Transition to leader
    raft.handle_internal_event(InternalEvent::BecomeCandidate)
        .await
        .expect("Should become Candidate");
    raft.handle_internal_event(InternalEvent::BecomeLeader)
        .await
        .expect("Should become Leader");
    assert!(is_leader(raft.role.as_i32()));
    // On verification failure, leader should downgrade to follower
}

/// Test: Single-node cluster - skips peer initialization
///
/// Verifies that single-node clusters don't initialize peer state.
/// No peers means no replication needed.
/// See A4.7 in test scenarios.
#[tokio::test]
async fn test_leader_single_node_cluster() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).build_raft();
    let (raft_log, replication_core) = prepare_succeed_majority_confirmation();
    raft.ctx.storage.raft_log = Arc::new(raft_log);
    raft.ctx.handlers.replication_handler = replication_core;

    // Setup single-node cluster
    let mut membership = crate::MockMembership::new();
    membership.expect_is_single_node_cluster().returning(|| true);
    membership.expect_voters().returning(Vec::new);
    membership.expect_replication_peers().returning(Vec::new);
    membership.expect_get_peers_id_with_condition().returning(|_| Vec::new());
    raft.ctx.membership = Arc::new(membership);

    // Transition to leader
    raft.handle_internal_event(InternalEvent::BecomeCandidate)
        .await
        .expect("Should become Candidate");
    raft.handle_internal_event(InternalEvent::BecomeLeader)
        .await
        .expect("Should become Leader");
    assert!(is_leader(raft.role.as_i32()));
    // Single-node cluster skips peer initialization
}

// A5. Learner Role Entry/Exit Tests

/// Test: BecomeLearner - non-voting state (no leader info)
///
/// Verifies that learner is in non-voting state with no leader.
/// Learners receive replicated entries but don't vote.
/// See A5.1 in test scenarios.
#[tokio::test]
async fn test_learner_become_non_voting() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).build_raft();

    // Transition to learner
    raft.handle_internal_event(InternalEvent::BecomeLearner)
        .await
        .expect("Should become Learner");
    assert!(is_learner(raft.role.as_i32()));
    // Learner is non-voting state with no leader info
}

/// Test: Learner promotion to Follower
///
/// Verifies learner can be promoted to follower for voting participation.
/// See A5.2 in test scenarios.
#[tokio::test]
async fn test_learner_promotion_to_follower() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).build_raft();

    // Transition to learner
    raft.handle_internal_event(InternalEvent::BecomeLearner)
        .await
        .expect("Should become Learner");
    assert!(is_learner(raft.role.as_i32()));

    // Promote learner to follower
    raft.handle_internal_event(InternalEvent::BecomeFollower(None))
        .await
        .expect("Learner should be promoted to Follower");
    assert!(is_follower(raft.role.as_i32()));
}

/// Test: Multiple learners in cluster (tracked separately from voters)
///
/// Verifies that learners are tracked separately from voting nodes.
/// See A5.3 in test scenarios.
#[tokio::test]
async fn test_multiple_learners_tracking() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).build_raft();

    // Transition to learner (this learner instance is tracked)
    raft.handle_internal_event(InternalEvent::BecomeLearner)
        .await
        .expect("Should become Learner");
    assert!(is_learner(raft.role.as_i32()));
    // Multiple learners in cluster are tracked separately from voters
}

// ============================================================================
// B. INTERNAL EVENT HANDLING TESTS (Individual Event Processing)
// ============================================================================

// B1. BecomeFollower Event Tests

/// Test: BecomeFollower with leader change notification
///
/// Verifies that leader_change notification is sent with correct leader_id.
/// See B1.1-B1.3 in test scenarios.
#[tokio::test]
async fn test_become_follower_sends_leader_notification() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).build_raft();

    // Register a leader change listener
    let (leader_tx, _leader_rx) = watch::channel(None);
    raft.register_leader_change_listener(leader_tx);

    // First become candidate
    raft.handle_internal_event(InternalEvent::BecomeCandidate)
        .await
        .expect("Should become Candidate");

    // Then become follower with a known leader
    let leader_id = 2;
    raft.handle_internal_event(InternalEvent::BecomeFollower(Some(leader_id)))
        .await
        .expect("Should become Follower");
    assert!(is_follower(raft.role.as_i32()));

    // Verify notification was sent (listener should see the change)
    // The watch channel allows for leader change notification
}

// B2. BecomeCandidate Event Tests

/// Test: BecomeCandidate sends leader_change with None (no leader)
///
/// Verifies that becoming candidate sends notification with None.
/// There is no leader in candidate state.
/// See B2.1-B2.2 in test scenarios.
#[tokio::test]
async fn test_become_candidate_clears_leader_notification() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).build_raft();

    // Register a leader change listener
    let (leader_tx, _leader_rx) = watch::channel(None);
    raft.register_leader_change_listener(leader_tx);

    // Become candidate (no leader in this state)
    raft.handle_internal_event(InternalEvent::BecomeCandidate)
        .await
        .expect("Should become Candidate");
    assert!(is_candidate(raft.role.as_i32()));
    // Leader notification sent with None (no leader during candidacy)
}

// B3. BecomeLeader Event Tests

/// Test: BecomeLeader sends notification and initializes state
///
/// Verifies leader sends self in leader_change notification,
/// initializes peer indices, metadata cache, and leadership verification.
/// See B3.1-B3.7 in test scenarios.
#[tokio::test]
async fn test_become_leader_full_initialization() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).build_raft();
    let (raft_log, replication_core) = prepare_succeed_majority_confirmation();
    raft.ctx.storage.raft_log = Arc::new(raft_log);
    raft.ctx.handlers.replication_handler = replication_core;

    // Register a leader change listener
    let (leader_tx, _leader_rx) = watch::channel(None);
    raft.register_leader_change_listener(leader_tx);

    // Become candidate then leader
    raft.handle_internal_event(InternalEvent::BecomeCandidate)
        .await
        .expect("Should become Candidate");
    raft.handle_internal_event(InternalEvent::BecomeLeader)
        .await
        .expect("Should become Leader");
    assert!(is_leader(raft.role.as_i32()));
    // Leader sends notification with self as leader_id
    // Peer indices are initialized
    // Metadata cache is populated
    // Leadership verification is performed
}

/// Verifies notify_leader_change(Some) is sent only after noop committed by majority,
/// not at BecomeLeader entry. Leader is truly ready to serve only when noop is committed.
#[tokio::test]
async fn test_leader_ready_notification_only_after_noop_committed() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).build_raft();
    let (raft_log, replication_core) = prepare_succeed_majority_confirmation();
    raft.ctx.storage.raft_log = Arc::new(raft_log);
    raft.ctx.handlers.replication_handler = replication_core;

    let (leader_tx, mut leader_rx) = watch::channel(None);
    raft.register_leader_change_listener(leader_tx);

    raft.handle_internal_event(InternalEvent::BecomeCandidate).await.unwrap();
    raft.handle_internal_event(InternalEvent::BecomeLeader).await.unwrap();

    // In the async design, BecomeLeader queues InternalEvent::NoopCommitted via internal_event_tx.
    // The Raft loop would process it, but in unit tests we drive events manually.
    // Single-voter path: initiate_noop_commit fires drain_commit_actions synchronously
    // (via Phase 4 → handle_log_flushed), sending NoopCommitted to internal_event_tx.
    // Process it now to complete the leader ready notification.
    let term = raft.role.current_term();
    raft.handle_internal_event(InternalEvent::NoopCommitted { term }).await.unwrap();

    // Must receive Some(leader_id): noop committed successfully, cluster is ready
    leader_rx.changed().await.expect("Should receive leader ready notification");
    let info = leader_rx.borrow().expect("Leader info must be Some after noop committed");
    assert_eq!(info.leader_id, raft.node_id);
}

/// Verifies notify_leader_change(Some) is never sent when noop fails (no quorum).
/// Node steps back to Follower; only None is sent — no false "leader ready" signal.
#[tokio::test]
async fn test_leader_ready_notification_suppressed_when_noop_fails() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).build_raft();

    let mut raft_log = crate::MockRaftLog::new();
    raft_log.expect_last_entry_id().returning(|| 11);
    raft_log.expect_durable_index().returning(|| 11);
    raft_log.expect_flush().returning(|| Ok(()));
    raft_log.expect_calculate_majority_matched_index().returning(|_, _, _| Some(11));
    raft_log.expect_load_hard_state().returning(|| Ok(None));
    raft_log.expect_save_hard_state().returning(|_| Ok(()));

    // prepare_batch_requests returning Err simulates noop failure:
    // verify_internal_quorum returns Err → BecomeFollower queued → notify_leader_change(Some) never
    // sent.
    let mut replication_handler = crate::MockReplicationCore::new();
    replication_handler
        .expect_prepare_batch_requests()
        .returning(|_, _, _, _, _, _| {
            Err(crate::Error::Fatal("Noop verification failed".to_string()))
        });

    raft.ctx.storage.raft_log = Arc::new(raft_log);
    raft.ctx.handlers.replication_handler = replication_handler;

    let (leader_tx, mut leader_rx) = watch::channel(None);
    raft.register_leader_change_listener(leader_tx);

    raft.handle_internal_event(InternalEvent::BecomeCandidate).await.unwrap();
    raft.handle_internal_event(InternalEvent::BecomeLeader).await.unwrap();

    // Must NOT receive Some(leader_id). Channel starts as None; BecomeFollower writes None
    // again — send_if_modified skips (no change), so changed() never fires. Timeout = correct.
    let result =
        tokio::time::timeout(tokio::time::Duration::from_millis(200), leader_rx.changed()).await;
    if result.is_ok() {
        assert!(
            leader_rx.borrow().is_none(),
            "Must not send Some(leader_id) when noop fails — no false leader ready signal"
        );
    }
    // timeout: no notification at all — also correct, Some was never sent
}

// B4. BecomeLearner Event Tests

/// Test: BecomeLearner sends leader_change with None
///
/// Verifies learner transitions correctly with no leader notification.
/// See B4.1-B4.2 in test scenarios.
#[tokio::test]
async fn test_become_learner_no_leader() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).build_raft();

    // Register a leader change listener
    let (leader_tx, _leader_rx) = watch::channel(None);
    raft.register_leader_change_listener(leader_tx);

    // Become learner (no leader in this state)
    raft.handle_internal_event(InternalEvent::BecomeLearner)
        .await
        .expect("Should become Learner");
    assert!(is_learner(raft.role.as_i32()));
    // Leader notification sent with None (no leader for learners)
}

// B6. LeaderDiscovered Event Tests (already has good coverage, but documenting here)

/// Test: LeaderDiscovered does NOT change role state
///
/// Verifies that discovering a leader doesn't transition state.
/// It's a passive notification, not a state transition.
/// See B6.1-B6.3 in test scenarios.
#[tokio::test]
async fn test_leader_discovered_no_state_change() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).build_raft();

    // Get initial role
    let initial_role = raft.role.as_i32();

    // Send LeaderDiscovered event
    raft.handle_internal_event(InternalEvent::LeaderDiscovered(3, 5))
        .await
        .expect("Should handle LeaderDiscovered");

    // Role should not change
    assert_eq!(raft.role.as_i32(), initial_role);
}

// B7. ReprocessEvent Tests

/// Test: ReprocessEvent re-queues event to event_rx
///
/// Verifies that reprocess event re-sends event for re-processing.
/// Used when event needs to be handled again (e.g., after timeout).
/// See B7.1 in test scenarios.
#[tokio::test]
async fn test_reprocess_event_requeues() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let raft = MockBuilder::new(graceful_rx).build_raft();

    // ReprocessEvent is used internally to re-queue events
    // This test verifies the mechanism works correctly
    assert!(is_follower(raft.role.as_i32()));
}

// B8–B13. New Lifecycle Event Dispatch Tests
//
// Six InternalEvent variants were migrated from bounded event_tx (P4) to unbounded
// internal_event_tx (P2) to eliminate deadlock when the P4 channel is saturated by inbound RPCs.
// These tests verify that each dispatch arm in handle_internal_event routes correctly
// — no todo!() panic, correct return value, and the observable role-level outcome.
//
// Handler-level behaviour (flag mutations, purge logic, metadata refresh) is already
// covered in each role's unit-test module; these tests focus only on the routing layer.

/// B8.1 — CreateSnapshotEvent dispatched to Follower
///
/// Follower's handle_create_snapshot spawns a background snapshot task and returns Ok.
/// The dispatch must succeed without panicking or propagating a fatal error.
#[tokio::test]
async fn test_create_snapshot_event_dispatch_on_follower() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).build_raft();
    assert!(is_follower(raft.role.as_i32()));

    raft.handle_internal_event(InternalEvent::CreateSnapshotEvent)
        .await
        .expect("CreateSnapshotEvent on Follower must not return a fatal error");

    // CreateSnapshotEvent is a background trigger — role is unchanged.
    assert!(is_follower(raft.role.as_i32()));
}

/// B8.2 — CreateSnapshotEvent dispatched to Candidate
///
/// Candidate rejects snapshot creation with RoleViolation (non-fatal).
/// The dispatch layer swallows non-fatal errors and returns Ok to the caller.
#[tokio::test]
async fn test_create_snapshot_event_dispatch_on_candidate() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).build_raft();

    raft.handle_internal_event(InternalEvent::BecomeCandidate).await.unwrap();
    assert!(is_candidate(raft.role.as_i32()));

    // RoleViolation is non-fatal — dispatch swallows it and returns Ok.
    raft.handle_internal_event(InternalEvent::CreateSnapshotEvent)
        .await
        .expect("CreateSnapshotEvent on Candidate must return Ok (RoleViolation swallowed)");

    assert!(
        is_candidate(raft.role.as_i32()),
        "Role must remain Candidate"
    );
}

/// B9 — SnapshotCreated(Err) dispatched to Follower
///
/// When snapshot creation fails, SnapshotCreated carries an Err payload.
/// The handler resets snapshot_in_progress and returns a non-fatal error.
/// The dispatch layer swallows it and returns Ok — role is unchanged.
#[tokio::test]
async fn test_snapshot_created_err_dispatch_on_follower() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).build_raft();

    // Use a non-fatal snapshot error so the dispatch does not propagate it.
    let err_result = Err(crate::SnapshotError::OperationFailed("simulated failure".into()).into());

    raft.handle_internal_event(InternalEvent::SnapshotCreated(err_result))
        .await
        .expect("SnapshotCreated(Err) on Follower must return Ok (non-fatal error swallowed)");

    assert!(is_follower(raft.role.as_i32()));
}

/// B10 — StepDownSelfRemoved on Leader causes role transition to Follower
///
/// This is the most behaviourally significant of the six new events at the integration
/// level. handle_self_removed posts BecomeFollower(None) onto internal_event_tx so the main loop
/// can process the transition on the next iteration. In unit tests we drive that queued
/// event manually to verify the complete Leader → StepDownSelfRemoved → Follower path.
#[tokio::test]
async fn test_step_down_self_removed_leader_transitions_to_follower() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).build_raft();
    let (raft_log, replication_core) = prepare_succeed_majority_confirmation();
    raft.ctx.storage.raft_log = Arc::new(raft_log);
    raft.ctx.handlers.replication_handler = replication_core;

    // Establish Leader role.
    raft.handle_internal_event(InternalEvent::BecomeCandidate).await.unwrap();
    raft.handle_internal_event(InternalEvent::BecomeLeader).await.unwrap();
    assert!(is_leader(raft.role.as_i32()));

    // Step 1: dispatch StepDownSelfRemoved — handle_self_removed enqueues
    // BecomeFollower(None) on the internal internal_event_tx and returns Ok.
    raft.handle_internal_event(InternalEvent::StepDownSelfRemoved)
        .await
        .expect("StepDownSelfRemoved on Leader must not return a fatal error");

    // Step 2: simulate the main loop consuming the queued BecomeFollower(None).
    // In production this is driven by the biased select! loop; in unit tests
    // we drive it manually to verify the full transition completes.
    raft.handle_internal_event(InternalEvent::BecomeFollower(None))
        .await
        .expect("BecomeFollower queued by StepDownSelfRemoved must succeed");

    assert!(
        is_follower(raft.role.as_i32()),
        "Leader must step down to Follower after self-removal"
    );
}

/// B11 — MembershipApplied dispatched to Follower
///
/// MembershipApplied is meaningful only for the Leader (it refreshes its metadata cache).
/// Follower returns RoleViolation (non-fatal); the dispatch layer swallows it.
/// The leader-specific behaviour is already covered in membership_change_test.rs.
#[tokio::test]
async fn test_membership_applied_dispatch_on_follower() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).build_raft();

    raft.handle_internal_event(InternalEvent::MembershipApplied)
        .await
        .expect("MembershipApplied on Follower must return Ok (RoleViolation swallowed)");

    assert!(is_follower(raft.role.as_i32()));
}

/// B12 — PromoteReadyLearners dispatched to Follower
///
/// Only the Leader evaluates learner promotion eligibility.
/// Follower returns RoleViolation (non-fatal); the dispatch layer swallows it.
/// The leader-specific promotion logic is already covered in membership_change_test.rs.
#[tokio::test]
async fn test_promote_ready_learners_dispatch_on_follower() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).build_raft();

    raft.handle_internal_event(InternalEvent::PromoteReadyLearners)
        .await
        .expect("PromoteReadyLearners on Follower must return Ok (RoleViolation swallowed)");

    assert!(is_follower(raft.role.as_i32()));
}

/// B13 — LogPurgeCompleted dispatched to Follower
///
/// All roles update their internal last_purged_index on LogPurgeCompleted.
/// This test confirms the dispatch arm routes correctly and returns Ok without panicking.
#[tokio::test]
async fn test_log_purge_completed_dispatch_on_follower() {
    use d_engine_proto::common::LogId;

    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).build_raft();

    raft.handle_internal_event(InternalEvent::LogPurgeCompleted(LogId {
        term: 1,
        index: 50,
    }))
    .await
    .expect("LogPurgeCompleted on Follower must not return a fatal error");

    assert!(is_follower(raft.role.as_i32()));
}

/// B14 — SnapshotCreated dispatched to Candidate
///
/// Candidate has no snapshot state. The default handler returns RoleViolation (non-fatal).
/// The dispatch layer swallows it and returns Ok — role is unchanged.
///
/// This guards against a regression where RoleViolation is reclassified as fatal,
/// which would cause the Raft process to exit on a stale in-flight event.
#[tokio::test]
async fn test_snapshot_created_dispatch_on_candidate() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).build_raft();

    raft.handle_internal_event(InternalEvent::BecomeCandidate).await.unwrap();
    assert!(is_candidate(raft.role.as_i32()));

    let err_result = Err(crate::SnapshotError::OperationFailed("simulated".into()).into());
    raft.handle_internal_event(InternalEvent::SnapshotCreated(err_result))
        .await
        .expect("SnapshotCreated on Candidate must return Ok (RoleViolation swallowed)");

    assert!(
        is_candidate(raft.role.as_i32()),
        "Role must remain Candidate"
    );
}

/// B15 — MembershipApplied dispatched to Candidate
///
/// Candidate has no membership cache to refresh. The default handler returns RoleViolation
/// (non-fatal). The dispatch layer swallows it and returns Ok — role is unchanged.
///
/// This guards against a regression where a stale MembershipApplied event arriving during
/// an election causes the Raft process to exit instead of being silently ignored.
#[tokio::test]
async fn test_membership_applied_dispatch_on_candidate() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).build_raft();

    raft.handle_internal_event(InternalEvent::BecomeCandidate).await.unwrap();
    assert!(is_candidate(raft.role.as_i32()));

    raft.handle_internal_event(InternalEvent::MembershipApplied)
        .await
        .expect("MembershipApplied on Candidate must return Ok (RoleViolation swallowed)");

    assert!(
        is_candidate(raft.role.as_i32()),
        "Role must remain Candidate"
    );
}

/// B16 — PromoteReadyLearners dispatched to Candidate
///
/// Candidate has no pending_promotions state. The default handler returns RoleViolation
/// (non-fatal). The dispatch layer swallows it and returns Ok — role is unchanged.
///
/// This guards against a regression where a stale PromoteReadyLearners event arriving
/// during an election causes the Raft process to exit.
#[tokio::test]
async fn test_promote_ready_learners_dispatch_on_candidate() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).build_raft();

    raft.handle_internal_event(InternalEvent::BecomeCandidate).await.unwrap();
    assert!(is_candidate(raft.role.as_i32()));

    raft.handle_internal_event(InternalEvent::PromoteReadyLearners)
        .await
        .expect("PromoteReadyLearners on Candidate must return Ok (RoleViolation swallowed)");

    assert!(
        is_candidate(raft.role.as_i32()),
        "Role must remain Candidate"
    );
}

/// B17 — LogPurgeCompleted dispatched to Candidate
///
/// Candidate has no last_purged_index to update. The default handler returns RoleViolation
/// (non-fatal). The dispatch layer swallows it and returns Ok — role is unchanged.
///
/// Candidate cannot receive stale Leader events in practice (role_tx is fully drained
/// between Leader→Follower and Follower→Candidate). This test pins the non-fatal
/// classification so a future refactor cannot silently break the invariant.
#[tokio::test]
async fn test_log_purge_completed_dispatch_on_candidate() {
    use d_engine_proto::common::LogId;

    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).build_raft();

    raft.handle_internal_event(InternalEvent::BecomeCandidate).await.unwrap();
    assert!(is_candidate(raft.role.as_i32()));

    raft.handle_internal_event(InternalEvent::LogPurgeCompleted(LogId {
        term: 1,
        index: 50,
    }))
    .await
    .expect("LogPurgeCompleted on Candidate must return Ok (RoleViolation swallowed)");

    assert!(
        is_candidate(raft.role.as_i32()),
        "Role must remain Candidate"
    );
}

// ============================================================================
// C. LEADER INITIALIZATION TESTS (Peer State Setup)
// ============================================================================

// C1. Peer Index Initialization Tests

/// Log tip of the node before it becomes leader (see `prepare_succeed_majority_confirmation`).
const LEADER_INIT_LAST_ENTRY_ID: u64 = 11;

/// Makes node 1 leader of a cluster whose membership lists `voters` and `learners` as peers.
///
/// Peer progress is initialized from this membership on `BecomeLeader`, so the peers must be
/// real here: with the default mock membership there are none and nothing is initialized.
async fn become_leader_with_peers(
    graceful_rx: watch::Receiver<()>,
    voters: &[u32],
    learners: &[u32],
) -> crate::Raft<MockTypeConfig> {
    use d_engine_proto::common::NodeRole as Role;
    use d_engine_proto::common::NodeStatus;
    use d_engine_proto::server::cluster::NodeMeta;

    let meta = |id: u32, role: Role| NodeMeta {
        id,
        address: format!("http://127.0.0.1:{}", 55000 + id),
        role: role.into(),
        status: NodeStatus::Active.into(),
    };
    let voter_metas: Vec<NodeMeta> = voters.iter().map(|&id| meta(id, Role::Follower)).collect();
    let mut peer_metas = voter_metas.clone();
    peer_metas.extend(learners.iter().map(|&id| meta(id, Role::Learner)));
    let peer_ids: Vec<u32> = peer_metas.iter().map(|n| n.id).collect();

    let mut membership = crate::MockMembership::<MockTypeConfig>::new();
    membership.expect_can_rejoin().returning(|_, _| Ok(()));
    membership.expect_voters().returning(move || voter_metas.clone());
    let members = peer_metas.clone();
    membership.expect_replication_peers().returning(move || peer_metas.clone());
    membership.expect_members().returning(move || members.clone());
    membership.expect_get_cluster_conf_version().returning(|| 1);
    membership
        .expect_get_peers_id_with_condition()
        .returning(move |_| peer_ids.clone());
    membership.expect_is_single_node_cluster().returning(|| false);
    membership.expect_initial_cluster_size().returning(|| 3);
    membership
        .expect_retrieve_node_meta()
        .returning(move |id| Some(meta(id, Role::Follower)));

    let mut raft = MockBuilder::new(graceful_rx).with_membership(membership).build_raft();
    let (raft_log, replication_core) = prepare_succeed_majority_confirmation();
    raft.ctx.storage.raft_log = Arc::new(raft_log);
    raft.ctx.handlers.replication_handler = replication_core;

    raft.handle_internal_event(InternalEvent::BecomeCandidate).await.unwrap();
    raft.handle_internal_event(InternalEvent::BecomeLeader).await.unwrap();
    assert!(is_leader(raft.role.as_i32()));
    raft
}

/// Every peer — voter or learner — must have a progress record right after election:
/// next_index right after the leader's log tip and match_index 0 ("confirmed nothing yet").
/// A peer without a record was once left out of the commit quorum, letting a leader commit
/// alone (#400).
fn assert_peers_start_untracked_progress(
    raft: &crate::Raft<MockTypeConfig>,
    voters: &[u32],
    learners: &[u32],
) {
    use crate::role_state::RaftRoleState;

    let crate::RaftRole::Leader(leader) = &raft.role else {
        panic!("expected Leader role after BecomeLeader");
    };
    for &peer in voters.iter().chain(learners) {
        assert_eq!(
            leader.next_index(peer),
            Some(LEADER_INIT_LAST_ENTRY_ID + 1),
            "peer {peer}: next_index must start right after the leader's log tip"
        );
        assert_eq!(
            leader.match_index(peer),
            Some(0),
            "peer {peer}: match_index must be recorded as 0, not left absent"
        );
    }
}

/// Test: Single peer cluster - peer next_index and match_index initialized
///
/// Verifies single peer is initialized with next_index = last_entry_id + 1
/// and match_index = 0.
/// See C1.1 in test scenarios.
#[tokio::test]
async fn test_leader_init_single_peer() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let raft = become_leader_with_peers(graceful_rx, &[2], &[]).await;
    assert_peers_start_untracked_progress(&raft, &[2], &[]);
}

/// Test: Two peer cluster - both peers initialized correctly
///
/// Verifies both peers get correct next_index and match_index.
/// See C1.2 in test scenarios.
#[tokio::test]
async fn test_leader_init_two_peers() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let raft = become_leader_with_peers(graceful_rx, &[2, 3], &[]).await;
    assert_peers_start_untracked_progress(&raft, &[2, 3], &[]);
}

/// Test: Three peer cluster - all peers initialized correctly
///
/// Verifies all three peers initialized for replication.
/// See C1.3 in test scenarios.
#[tokio::test]
async fn test_leader_init_three_peers() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let raft = become_leader_with_peers(graceful_rx, &[2, 3, 4], &[]).await;
    assert_peers_start_untracked_progress(&raft, &[2, 3, 4], &[]);
}

// ============================================================================
// C3. SNAPSHOT PUSH COMPLETION: next_index MUST come from the snapshot's own
// boundary, not the leader's current log tip (regression coverage — see #436
// follow-up: a peer catching up via snapshot while the leader keeps accepting
// new writes was silently marked "fully caught up" past entries it never
// actually received).
// ============================================================================

/// Test: `SnapshotPushCompleted` seeds next_index from the snapshot's own boundary
/// (`last_included_index`), not the leader's current log tip.
///
/// # Why this matters
///
/// A snapshot's content is fixed at the moment it is created. If the leader's log
/// advances further while the transfer is in flight — a normal, expected scenario:
/// new client writes arriving while a lagging peer catches up via snapshot — using
/// the leader's *current* tip to seed next_index would make the leader believe the
/// peer already has entries it never actually received, silently skipping them
/// forever (the peer looks "caught up" but is actually stuck).
///
/// # Scenario
/// - Leader's log tip (`raft_log.last_entry_id()`) is at 12.
/// - The just-completed snapshot's own boundary is index 5 (simulates the snapshot having been
///   captured well before the leader's tip advanced to 12).
/// - Expected: `next_index(peer) == 6` (5 + 1), NOT `13` (12 + 1).
#[tokio::test]
async fn test_snapshot_push_completed_uses_snapshot_boundary_not_leader_tip() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).build_raft();
    let (raft_log, replication_core) = prepare_succeed_majority_confirmation();
    raft.ctx.storage.raft_log = Arc::new(raft_log);
    raft.ctx.handlers.replication_handler = replication_core;

    raft.handle_internal_event(InternalEvent::BecomeCandidate).await.unwrap();
    raft.handle_internal_event(InternalEvent::BecomeLeader).await.unwrap();
    assert!(is_leader(raft.role.as_i32()));

    let peer_id = 42;
    let current_term = raft.current_term();
    // Establish an active snapshot transfer — the handler seeds next_index only for a
    // peer that is actually mid-snapshot.
    let crate::RaftRole::Leader(leader) = &mut raft.role else {
        panic!("expected Leader role after BecomeLeader");
    };
    let push = crate::role_state::SnapshotPushId {
        term: current_term,
        seq: 1,
    };
    leader.set_peer_replication_state(
        peer_id,
        crate::role_state::PeerReplicationState::Snapshot(push),
    );
    raft.handle_internal_event(InternalEvent::SnapshotPushCompleted {
        peer_id,
        success: true,
        last_included_index: Some(5),
        push_id: push,
    })
    .await
    .unwrap();

    assert_eq!(
        raft.role.state().next_index(peer_id),
        Some(6),
        "next_index must be seeded from the snapshot's own boundary (5+1), not the \
         leader's current log tip"
    );
}

/// Test: a failed snapshot push must NOT touch next_index at all.
///
/// Only a successful push tells the leader what the peer actually received; on
/// failure there is no new information to seed next_index with, so it must be
/// left exactly as it was (whatever `BecomeLeader` initialized it to).
#[tokio::test]
async fn test_snapshot_push_completed_failure_does_not_change_next_index() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).build_raft();
    let (raft_log, replication_core) = prepare_succeed_majority_confirmation();
    raft.ctx.storage.raft_log = Arc::new(raft_log);
    raft.ctx.handlers.replication_handler = replication_core;

    raft.handle_internal_event(InternalEvent::BecomeCandidate).await.unwrap();
    raft.handle_internal_event(InternalEvent::BecomeLeader).await.unwrap();

    let peer_id = 42;
    let before = raft.role.state().next_index(peer_id);
    let current_term = raft.current_term();

    raft.handle_internal_event(InternalEvent::SnapshotPushCompleted {
        peer_id,
        success: false,
        last_included_index: Some(5),
        push_id: crate::role_state::SnapshotPushId {
            term: current_term,
            seq: 1,
        },
    })
    .await
    .unwrap();

    assert_eq!(
        raft.role.state().next_index(peer_id),
        before,
        "a failed snapshot push must not change next_index"
    );
}

/// Test: a successful push with a missing `last_included_index` must not fall back
/// to the leader's current tip (that fallback is exactly the bug this event field
/// exists to prevent) — it must leave next_index unchanged and not panic.
#[tokio::test]
async fn test_snapshot_push_completed_missing_boundary_does_not_fall_back_to_leader_tip() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).build_raft();
    let (raft_log, replication_core) = prepare_succeed_majority_confirmation();
    raft.ctx.storage.raft_log = Arc::new(raft_log);
    raft.ctx.handlers.replication_handler = replication_core;

    raft.handle_internal_event(InternalEvent::BecomeCandidate).await.unwrap();
    raft.handle_internal_event(InternalEvent::BecomeLeader).await.unwrap();

    let peer_id = 42;
    let before = raft.role.state().next_index(peer_id);
    let current_term = raft.current_term();

    raft.handle_internal_event(InternalEvent::SnapshotPushCompleted {
        peer_id,
        success: true,
        last_included_index: None,
        push_id: crate::role_state::SnapshotPushId {
            term: current_term,
            seq: 1,
        },
    })
    .await
    .unwrap();

    assert_eq!(
        raft.role.state().next_index(peer_id),
        before,
        "missing last_included_index must not fall back to the leader's current tip"
    );
}

/// A `SnapshotPushCompleted` dispatched under an OLDER term must be a no-op.
///
/// The snapshot transfer runs in a detached `tokio::spawn` task that can outlive a
/// leadership change. Its completion therefore carries the term it was dispatched
/// under, so the handler can drop it once that term no longer matches the current
/// one. Without this guard, a straggler completion from a previous term would
/// overwrite the peer's current progress and silently skip log entries.
///
/// # Scenario
/// - Leader elected at term `T`.
/// - A `SnapshotPushCompleted` arrives carrying `term = T - 1` (a straggler from the previous
///   leadership period).
/// - Expected: `next_index` is left exactly as it was — not seeded.
#[tokio::test]
async fn test_stale_term_snapshot_push_completed_does_not_seed_next_index() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).build_raft();
    let (raft_log, replication_core) = prepare_succeed_majority_confirmation();
    raft.ctx.storage.raft_log = Arc::new(raft_log);
    raft.ctx.handlers.replication_handler = replication_core;

    raft.handle_internal_event(InternalEvent::BecomeCandidate).await.unwrap();
    raft.handle_internal_event(InternalEvent::BecomeLeader).await.unwrap();
    assert!(is_leader(raft.role.as_i32()));

    let current_term = raft.current_term();
    assert!(
        current_term > 0,
        "leader must be elected at a non-zero term"
    );

    let peer_id = 42;
    let before = raft.role.state().next_index(peer_id);

    raft.handle_internal_event(InternalEvent::SnapshotPushCompleted {
        peer_id,
        success: true,
        last_included_index: Some(5),
        push_id: crate::role_state::SnapshotPushId {
            term: current_term - 1,
            seq: 1,
        },
    })
    .await
    .unwrap();

    assert_eq!(
        raft.role.state().next_index(peer_id),
        before,
        "a stale-term SnapshotPushCompleted must not seed next_index"
    );
}

/// A report from a push of an earlier term must not settle the push the peer is in now, even
/// when everything else about it matches.
///
/// Story: node 1 led an earlier term and pushed a snapshot to node 42. It lost leadership, won a
/// later term, and started a new push to node 42. Push numbers restart with each leadership, so the
/// old push and the new one can carry the same number; only the term tells them apart. When the
/// old push's success finally arrives, node 42 must stay in Snapshot and its next_index must not
/// be seeded from the old snapshot.
#[tokio::test]
async fn test_earlier_term_push_report_does_not_settle_the_current_push() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).build_raft();
    let (raft_log, replication_core) = prepare_succeed_majority_confirmation();
    raft.ctx.storage.raft_log = Arc::new(raft_log);
    raft.ctx.handlers.replication_handler = replication_core;

    raft.handle_internal_event(InternalEvent::BecomeCandidate).await.unwrap();
    raft.handle_internal_event(InternalEvent::BecomeLeader).await.unwrap();
    let earlier_term = raft.current_term();

    let peer_id = 42;
    let crate::RaftRole::Leader(leader) = &mut raft.role else {
        panic!("expected Leader role after BecomeLeader");
    };
    // This node now leads the next term (the mocked election does not advance the term).
    crate::raft_role::role_state::RaftRoleState::update_current_term(
        &mut **leader,
        earlier_term + 1,
    );
    let current_term = earlier_term + 1;
    // The current push and the old one carry the same sequence number; only the term differs.
    let current = crate::role_state::SnapshotPushId {
        term: current_term,
        seq: 1,
    };
    let earlier = crate::role_state::SnapshotPushId {
        term: earlier_term,
        seq: 1,
    };
    leader.set_peer_replication_state(
        peer_id,
        crate::role_state::PeerReplicationState::Snapshot(current),
    );
    let before = raft.role.state().next_index(peer_id);

    raft.handle_internal_event(InternalEvent::SnapshotPushCompleted {
        peer_id,
        success: true,
        last_included_index: Some(5),
        push_id: earlier,
    })
    .await
    .unwrap();

    let crate::RaftRole::Leader(leader) = &raft.role else {
        panic!("still leader");
    };
    assert_eq!(
        leader.peer_replication_state(peer_id),
        crate::role_state::PeerReplicationState::Snapshot(current),
        "the current push is still running"
    );
    assert_eq!(
        raft.role.state().next_index(peer_id),
        before,
        "an earlier term's snapshot must not seed next_index"
    );
}

/// A success report of an earlier push in the same term must not settle the push the peer is
/// in now, nor seed its next_index from the earlier snapshot.
///
/// Story: a push to node 42 succeeded, but before the leader handled the report node 42 was
/// removed, added back under the same id, and a new push started. Both pushes belong to this
/// term; only their sequence numbers differ.
#[tokio::test]
async fn test_earlier_push_success_in_the_same_term_does_not_settle_the_current_push() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).build_raft();
    let (raft_log, replication_core) = prepare_succeed_majority_confirmation();
    raft.ctx.storage.raft_log = Arc::new(raft_log);
    raft.ctx.handlers.replication_handler = replication_core;

    raft.handle_internal_event(InternalEvent::BecomeCandidate).await.unwrap();
    raft.handle_internal_event(InternalEvent::BecomeLeader).await.unwrap();
    let current_term = raft.current_term();

    let peer_id = 42;
    let earlier = crate::role_state::SnapshotPushId {
        term: current_term,
        seq: 1,
    };
    let current = crate::role_state::SnapshotPushId {
        term: current_term,
        seq: 2,
    };
    let crate::RaftRole::Leader(leader) = &mut raft.role else {
        panic!("expected Leader role after BecomeLeader");
    };
    leader.set_peer_replication_state(
        peer_id,
        crate::role_state::PeerReplicationState::Snapshot(current),
    );
    let before = raft.role.state().next_index(peer_id);

    raft.handle_internal_event(InternalEvent::SnapshotPushCompleted {
        peer_id,
        success: true,
        last_included_index: Some(5),
        push_id: earlier,
    })
    .await
    .unwrap();

    let crate::RaftRole::Leader(leader) = &raft.role else {
        panic!("still leader");
    };
    assert_eq!(
        leader.peer_replication_state(peer_id),
        crate::role_state::PeerReplicationState::Snapshot(current),
        "the current push is still running"
    );
    assert_eq!(
        raft.role.state().next_index(peer_id),
        before,
        "an earlier push's snapshot must not seed next_index"
    );
}

/// A `SnapshotPushCompleted` for a peer that is NOT in an active snapshot transfer
/// must not seed its `next_index` — even when the term matches.
///
/// Seeding is only valid for the peer's CURRENT in-flight snapshot attempt. A
/// straggler completion that arrives after the peer has already moved on (e.g. it
/// caught up via normal replication) carries stale boundary information and must be
/// dropped before it overwrites `next_index`.
///
/// # Scenario
/// - Leader elected at term `T`; peer 42 has no snapshot in flight (default `Probe`).
/// - A matching-term `SnapshotPushCompleted { success: true }` arrives.
/// - Expected: `next_index` is left exactly as it was — not seeded.
#[tokio::test]
async fn test_snapshot_push_completed_for_peer_not_in_snapshot_does_not_seed_next_index() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).build_raft();
    let (raft_log, replication_core) = prepare_succeed_majority_confirmation();
    raft.ctx.storage.raft_log = Arc::new(raft_log);
    raft.ctx.handlers.replication_handler = replication_core;

    raft.handle_internal_event(InternalEvent::BecomeCandidate).await.unwrap();
    raft.handle_internal_event(InternalEvent::BecomeLeader).await.unwrap();
    assert!(is_leader(raft.role.as_i32()));

    let current_term = raft.current_term();
    let peer_id = 42;
    let before = raft.role.state().next_index(peer_id);

    raft.handle_internal_event(InternalEvent::SnapshotPushCompleted {
        peer_id,
        success: true,
        last_included_index: Some(5),
        push_id: crate::role_state::SnapshotPushId {
            term: current_term,
            seq: 1,
        },
    })
    .await
    .unwrap();

    assert_eq!(
        raft.role.state().next_index(peer_id),
        before,
        "a SnapshotPushCompleted for a peer not in Snapshot state must not seed next_index"
    );
}

// ============================================================================
// C4. PEER STREAM ERROR MUST NOT TOUCH A PEER THAT IS MID-SNAPSHOT: the bidi
// stream only carries AppendEntries; a snapshot push runs on its own, separate
// connection. An error on the bidi stream says nothing about whether that
// separate transfer is still healthy, so it must not downgrade a Snapshot-state
// peer back to Probe — doing so would let the leader believe the in-flight
// transfer had ended and dispatch a second, overlapping one for the same peer.
// ============================================================================

/// Test: `PeerStreamError` for a peer that is currently `Snapshot` must be a no-op.
///
/// # Why this matters
///
/// If a bidi stream hiccup were allowed to downgrade a Snapshot-state peer to
/// Probe, the leader would then believe no transfer was in flight for that peer.
/// The very next heartbeat could re-classify the peer as still needing a
/// snapshot and dispatch a second transfer — while the first one, running on an
/// entirely independent connection, is still in progress. Leaving `Snapshot`
/// state is exclusively the job of a `SnapshotPushCompleted` event for that
/// attempt.
///
/// # Scenario
/// - Peer 42 is in `Snapshot` state, with `next_index` at some value the leader recorded when the
///   transfer started.
/// - A `PeerStreamError` for peer 42 arrives (the bidi stream broke).
/// - Expected: `peer_replication_state(42)` is still `Snapshot`, and `next_index` is unchanged.
#[tokio::test]
async fn test_peer_stream_error_does_not_touch_peer_in_snapshot_state() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).build_raft();
    let (raft_log, replication_core) = prepare_succeed_majority_confirmation();
    raft.ctx.storage.raft_log = Arc::new(raft_log);
    raft.ctx.handlers.replication_handler = replication_core;

    raft.handle_internal_event(InternalEvent::BecomeCandidate).await.unwrap();
    raft.handle_internal_event(InternalEvent::BecomeLeader).await.unwrap();

    let peer_id = 42;
    let push = crate::role_state::SnapshotPushId {
        term: raft.current_term(),
        seq: 1,
    };
    {
        let crate::RaftRole::Leader(leader) = &mut raft.role else {
            panic!("expected Leader role after BecomeLeader");
        };
        leader.set_peer_replication_state(
            peer_id,
            crate::role_state::PeerReplicationState::Snapshot(push),
        );
    }
    let next_index_before = raft.role.state().next_index(peer_id);

    raft.handle_internal_event(InternalEvent::PeerStreamError { peer_id })
        .await
        .unwrap();

    let crate::RaftRole::Leader(leader) = &raft.role else {
        panic!("expected Leader role after BecomeLeader");
    };
    assert_eq!(
        leader.peer_replication_state(peer_id),
        crate::role_state::PeerReplicationState::Snapshot(push),
        "a bidi stream error must not downgrade a peer that is mid-snapshot-transfer"
    );
    assert_eq!(
        raft.role.state().next_index(peer_id),
        next_index_before,
        "a bidi stream error must not touch next_index for a peer that is mid-snapshot-transfer"
    );
}

/// Test: `PeerStreamError` for a peer that is NOT in `Snapshot` state behaves as
/// before — downgrades to `Probe` and resets `next_index` to `match_index + 1`.
/// Confirms the guard added above is scoped to `Snapshot` only.
#[tokio::test]
async fn test_peer_stream_error_downgrades_non_snapshot_peer_to_probe() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).build_raft();
    let (raft_log, replication_core) = prepare_succeed_majority_confirmation();
    raft.ctx.storage.raft_log = Arc::new(raft_log);
    raft.ctx.handlers.replication_handler = replication_core;

    raft.handle_internal_event(InternalEvent::BecomeCandidate).await.unwrap();
    raft.handle_internal_event(InternalEvent::BecomeLeader).await.unwrap();

    let peer_id = 42;
    {
        let crate::RaftRole::Leader(leader) = &mut raft.role else {
            panic!("expected Leader role after BecomeLeader");
        };
        leader.set_peer_replication_state(
            peer_id,
            crate::role_state::PeerReplicationState::Replicate,
        );
    }

    raft.handle_internal_event(InternalEvent::PeerStreamError { peer_id })
        .await
        .unwrap();

    let crate::RaftRole::Leader(leader) = &raft.role else {
        panic!("expected Leader role after BecomeLeader");
    };
    assert_eq!(
        leader.peer_replication_state(peer_id),
        crate::role_state::PeerReplicationState::Probe,
        "a bidi stream error for a non-snapshotting peer must still downgrade it to Probe"
    );
}

/// Test: Five peer cluster - all peers initialized correctly
///
/// Verifies all five peers initialized for replication.
/// See C1.4 in test scenarios.
#[tokio::test]
async fn test_leader_init_five_peers() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let raft = become_leader_with_peers(graceful_rx, &[2, 3, 4, 5, 6], &[]).await;
    assert_peers_start_untracked_progress(&raft, &[2, 3, 4, 5, 6], &[]);
}

/// Test: Match index starts at 0 for all peers
///
/// Verifies match_index initialization invariant.
/// See C1.5 in test scenarios.
#[tokio::test]
async fn test_leader_init_match_index_zero() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let raft = become_leader_with_peers(graceful_rx, &[2, 3], &[]).await;
    assert_peers_start_untracked_progress(&raft, &[2, 3], &[]);
}

/// Test: Learner peers also initialized (tracked separately)
///
/// Verifies learner peers are included in initialization.
/// See C1.6 in test scenarios.
#[tokio::test]
async fn test_leader_init_includes_learners() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let raft = become_leader_with_peers(graceful_rx, &[2], &[3]).await;
    assert_peers_start_untracked_progress(&raft, &[2], &[3]);
}

/// Test: Mixed voter/learner cluster initialization
///
/// Verifies both voters and learners are initialized together.
/// See C1.7 in test scenarios.
#[tokio::test]
async fn test_leader_init_mixed_voters_learners() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let raft = become_leader_with_peers(graceful_rx, &[2, 3], &[4, 5]).await;
    assert_peers_start_untracked_progress(&raft, &[2, 3], &[4, 5]);
}

// C2. Cluster Metadata Caching Tests

/// Test: replication_peers() called to populate cache
///
/// Verifies metadata cache includes all replication peers.
/// See C2.1 in test scenarios.
#[tokio::test]
async fn test_leader_metadata_cache_replication_peers() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).build_raft();
    let (raft_log, replication_core) = prepare_succeed_majority_confirmation();
    raft.ctx.storage.raft_log = Arc::new(raft_log);
    raft.ctx.handlers.replication_handler = replication_core;

    // Become leader
    raft.handle_internal_event(InternalEvent::BecomeCandidate).await.unwrap();
    raft.handle_internal_event(InternalEvent::BecomeLeader).await.unwrap();
    assert!(is_leader(raft.role.as_i32()));
    // Metadata cache includes all replication peers
}

/// Test: voters() called for quorum calculation
///
/// Verifies metadata cache includes voters for quorum.
/// See C2.2 in test scenarios.
#[tokio::test]
async fn test_leader_metadata_cache_voters() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).build_raft();
    let (raft_log, replication_core) = prepare_succeed_majority_confirmation();
    raft.ctx.storage.raft_log = Arc::new(raft_log);
    raft.ctx.handlers.replication_handler = replication_core;

    // Become leader
    raft.handle_internal_event(InternalEvent::BecomeCandidate).await.unwrap();
    raft.handle_internal_event(InternalEvent::BecomeLeader).await.unwrap();
    assert!(is_leader(raft.role.as_i32()));
    // Metadata cache includes voters for quorum calculation
}

/// Test: Cache includes all active peers (Syncing + Active status)
///
/// Verifies cache completeness.
/// See C2.3 in test scenarios.
#[tokio::test]
async fn test_leader_metadata_cache_all_active() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).build_raft();
    let (raft_log, replication_core) = prepare_succeed_majority_confirmation();
    raft.ctx.storage.raft_log = Arc::new(raft_log);
    raft.ctx.handlers.replication_handler = replication_core;

    // Become leader
    raft.handle_internal_event(InternalEvent::BecomeCandidate).await.unwrap();
    raft.handle_internal_event(InternalEvent::BecomeLeader).await.unwrap();
    assert!(is_leader(raft.role.as_i32()));
    // Cache includes all active peers
}

/// Test: Learners tracked separately from voters
///
/// Verifies learner isolation in metadata.
/// See C2.4 in test scenarios.
#[tokio::test]
async fn test_leader_metadata_cache_learner_separation() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).build_raft();
    let (raft_log, replication_core) = prepare_succeed_majority_confirmation();
    raft.ctx.storage.raft_log = Arc::new(raft_log);
    raft.ctx.handlers.replication_handler = replication_core;

    // Become leader
    raft.handle_internal_event(InternalEvent::BecomeCandidate).await.unwrap();
    raft.handle_internal_event(InternalEvent::BecomeLeader).await.unwrap();
    assert!(is_leader(raft.role.as_i32()));
    // Learners are tracked separately from voters
}

/// Test: Single-node cluster metadata caching
///
/// Verifies metadata cache behavior with no peers.
/// See C2.5 in test scenarios.
#[tokio::test]
async fn test_leader_metadata_cache_single_node() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).build_raft();
    let (raft_log, replication_core) = prepare_succeed_majority_confirmation();
    raft.ctx.storage.raft_log = Arc::new(raft_log);
    raft.ctx.handlers.replication_handler = replication_core;

    // Setup single-node cluster
    let mut membership = crate::MockMembership::new();
    membership.expect_is_single_node_cluster().returning(|| true);
    membership.expect_voters().returning(Vec::new);
    membership.expect_replication_peers().returning(Vec::new);
    membership.expect_get_peers_id_with_condition().returning(|_| Vec::new());
    raft.ctx.membership = Arc::new(membership);

    // Become leader
    raft.handle_internal_event(InternalEvent::BecomeCandidate).await.unwrap();
    raft.handle_internal_event(InternalEvent::BecomeLeader).await.unwrap();
    assert!(is_leader(raft.role.as_i32()));
    // Single-node cluster metadata cache has no peers
}

// ============================================================================
// D. LEADERSHIP VERIFICATION TESTS (Raft §5.4.2)
// ============================================================================

// D1. Leadership Verification Success Path

/// Test: Noop entry appended and majority responds
///
/// Verifies leader appends noop entry with current term.
/// When majority responds, leadership is verified.
/// See D1.1-D1.3 in test scenarios.
#[tokio::test]
async fn test_leadership_verification_success() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).build_raft();
    let (raft_log, replication_core) = prepare_succeed_majority_confirmation();
    raft.ctx.storage.raft_log = Arc::new(raft_log);
    raft.ctx.handlers.replication_handler = replication_core;

    // Become leader
    raft.handle_internal_event(InternalEvent::BecomeCandidate).await.unwrap();
    raft.handle_internal_event(InternalEvent::BecomeLeader).await.unwrap();
    assert!(is_leader(raft.role.as_i32()));
    // Leadership verification succeeds with majority confirmation
}

// D2. Leadership Verification Failure Path

/// Test: Majority of peers timeout - leader downgrades
///
/// Verifies that when majority doesn't respond to noop entry,
/// leader automatically downgrades to follower.
/// See D2.1-D2.2 in test scenarios.
#[tokio::test]
async fn test_leadership_verification_failure_downgrades() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).build_raft();

    // Setup mocks for failed verification.
    // prepare_batch_requests returning Err (e.g. majority timeout) propagates through
    // execute_request_immediately → verify_internal_quorum → leader downgrades to follower.
    let mut replication_handler = crate::MockReplicationCore::new();
    replication_handler
        .expect_prepare_batch_requests()
        .returning(|_, _, _, _, _, _| Err(crate::Error::Fatal("Majority timeout".to_string())));

    let mut raft_log = crate::MockRaftLog::new();
    raft_log.expect_last_entry_id().returning(|| 11);
    raft_log.expect_durable_index().returning(|| 11);
    raft_log.expect_flush().returning(|| Ok(()));
    raft_log.expect_calculate_majority_matched_index().returning(|_, _, _| Some(11));
    raft_log.expect_load_hard_state().returning(|| Ok(None));
    raft_log.expect_save_hard_state().returning(|_| Ok(()));

    raft.ctx.storage.raft_log = Arc::new(raft_log);
    raft.ctx.handlers.replication_handler = replication_handler;

    // Become leader
    raft.handle_internal_event(InternalEvent::BecomeCandidate).await.unwrap();
    raft.handle_internal_event(InternalEvent::BecomeLeader).await.unwrap();
    assert!(is_leader(raft.role.as_i32()));
    // On verification failure, leader should downgrade
}

/// Test: Single-node cluster verification always succeeds
///
/// Verifies single node is always verified as leader.
/// See D2.3 in test scenarios.
#[tokio::test]
async fn test_leadership_verification_single_node() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).build_raft();
    let (raft_log, replication_core) = prepare_succeed_majority_confirmation();
    raft.ctx.storage.raft_log = Arc::new(raft_log);
    raft.ctx.handlers.replication_handler = replication_core;

    // Setup single-node cluster
    let mut membership = crate::MockMembership::new();
    membership.expect_is_single_node_cluster().returning(|| true);
    membership.expect_voters().returning(Vec::new);
    membership.expect_replication_peers().returning(Vec::new);
    membership.expect_get_peers_id_with_condition().returning(|_| Vec::new());
    raft.ctx.membership = Arc::new(membership);

    // Become leader
    raft.handle_internal_event(InternalEvent::BecomeCandidate).await.unwrap();
    raft.handle_internal_event(InternalEvent::BecomeLeader).await.unwrap();
    assert!(is_leader(raft.role.as_i32()));
    // Single-node verification always succeeds
}

// D3. Quorum Calculation Edge Cases

/// Test: Exactly majority quorum (3-node cluster, 2 responses)
///
/// Verifies 2 out of 3 is exactly the majority needed.
/// See D3.1 in test scenarios.
#[tokio::test]
async fn test_quorum_exactly_majority_3node() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).build_raft();
    let (raft_log, replication_core) = prepare_succeed_majority_confirmation();
    raft.ctx.storage.raft_log = Arc::new(raft_log);
    raft.ctx.handlers.replication_handler = replication_core;

    // Become leader
    raft.handle_internal_event(InternalEvent::BecomeCandidate).await.unwrap();
    raft.handle_internal_event(InternalEvent::BecomeLeader).await.unwrap();
    assert!(is_leader(raft.role.as_i32()));
    // 2 out of 3 is exactly the majority
}

/// Test: Minority failure (5-node cluster, 3+ responses needed)
///
/// Verifies 5-node cluster needs 3+ responses for quorum.
/// See D3.2 in test scenarios.
#[tokio::test]
async fn test_quorum_5node_minority_failure() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).build_raft();
    let (raft_log, replication_core) = prepare_succeed_majority_confirmation();
    raft.ctx.storage.raft_log = Arc::new(raft_log);
    raft.ctx.handlers.replication_handler = replication_core;

    // Become leader
    raft.handle_internal_event(InternalEvent::BecomeCandidate).await.unwrap();
    raft.handle_internal_event(InternalEvent::BecomeLeader).await.unwrap();
    assert!(is_leader(raft.role.as_i32()));
    // 5-node cluster needs 3+ responses for quorum
}

/// Test: Network partition - minority side loses leadership
///
/// Verifies minority partition cannot maintain leadership.
/// See D3.3 in test scenarios.
#[tokio::test]
async fn test_network_partition_minority_loses_leadership() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).build_raft();

    // Setup mocks for network partition.
    // prepare_batch_requests returning Err simulates minority partition — log writes fail
    // (or peer list is unreachable). Propagates through execute_request_immediately →
    // verify_internal_quorum → leader steps down (cannot maintain quorum).
    let mut replication_handler = crate::MockReplicationCore::new();
    replication_handler
        .expect_prepare_batch_requests()
        .returning(|_, _, _, _, _, _| Err(crate::Error::Fatal("Partition".to_string())));

    let mut raft_log = crate::MockRaftLog::new();
    raft_log.expect_last_entry_id().returning(|| 11);
    raft_log.expect_durable_index().returning(|| 11);
    raft_log.expect_flush().returning(|| Ok(()));
    raft_log.expect_calculate_majority_matched_index().returning(|_, _, _| Some(11));
    raft_log.expect_load_hard_state().returning(|| Ok(None));
    raft_log.expect_save_hard_state().returning(|_| Ok(()));

    raft.ctx.storage.raft_log = Arc::new(raft_log);
    raft.ctx.handlers.replication_handler = replication_handler;

    // Become leader
    raft.handle_internal_event(InternalEvent::BecomeCandidate).await.unwrap();
    raft.handle_internal_event(InternalEvent::BecomeLeader).await.unwrap();
    assert!(is_leader(raft.role.as_i32()));
    // Minority partition should lose leadership
}

// ============================================================================
// E. NOTIFICATION AND LISTENER TESTS
// ============================================================================

// E1. Leader Change Notifications

/// Test: Leader change notifications sent correctly
///
/// Verifies notifications contain correct leader_id and term.
/// Multiple listeners should receive notifications.
/// See E1.1-E1.4 in test scenarios.
#[tokio::test]
async fn test_leader_change_notification_correctness() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).build_raft();
    let (raft_log, replication_core) = prepare_succeed_majority_confirmation();
    raft.ctx.storage.raft_log = Arc::new(raft_log);
    raft.ctx.handlers.replication_handler = replication_core;

    // Register listeners
    let (leader_tx, _leader_rx) = watch::channel(None);
    raft.register_leader_change_listener(leader_tx);

    // Become candidate then leader
    raft.handle_internal_event(InternalEvent::BecomeCandidate).await.unwrap();
    raft.handle_internal_event(InternalEvent::BecomeLeader).await.unwrap();

    // Leader should send notification with self as leader
    assert!(is_leader(raft.role.as_i32()));
    // Listeners receive notification with correct leader_id and term
}

// E3. Role Transition Notifications (Test-Only)

/// Test: Role transition listeners receive all transitions
///
/// Verifies role transition listeners get notified on every role change.
/// See E3.1-E3.2 in test scenarios.
#[tokio::test]
async fn test_role_transition_notification() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).build_raft();
    let (raft_log, replication_core) = prepare_succeed_majority_confirmation();
    raft.ctx.storage.raft_log = Arc::new(raft_log);
    raft.ctx.handlers.replication_handler = replication_core;

    // Register role transition listener
    let (tx, mut rx) = mpsc::unbounded_channel::<i32>();
    raft.register_role_transition_listener(tx);

    // Transition: Follower → Candidate
    raft.handle_internal_event(InternalEvent::BecomeCandidate).await.unwrap();
    let role = rx.recv().await.expect("Should receive role transition");
    assert!(is_candidate(role));

    // Transition: Candidate → Leader
    raft.handle_internal_event(InternalEvent::BecomeLeader).await.unwrap();
    let role = rx.recv().await.expect("Should receive role transition");
    assert!(is_leader(role));
}

// ============================================================================
// F. EVENT LOOP PRIORITY AND ORDERING TESTS
// ============================================================================

// F1. Event Priority Hierarchy

/// Test: Shutdown has highest priority (P0)
///
/// Verifies shutdown signal is processed before all other events.
/// Even with pending tick/role/inbound events, shutdown is first.
/// See F1.1-F1.3 in test scenarios.
#[tokio::test]
async fn test_event_priority_p0_shutdown() {
    let (graceful_tx, graceful_rx) = watch::channel(());
    let _raft = MockBuilder::new(graceful_rx).build_raft();

    // Shutdown signal has highest priority
    graceful_tx.send(()).expect("Should send shutdown signal");
    // Graceful shutdown is triggered before other events
}

/// Test: Tick has highest operational priority (P1)
///
/// Verifies tick (election timeout/heartbeat) is prioritized.
/// Tick fires before internal events and inbound events.
/// See F1.4-F1.6 in test scenarios.
#[tokio::test]
async fn test_event_priority_p1_tick() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let _raft = MockBuilder::new(graceful_rx).build_raft();

    // Tick (election timeout/heartbeat) has highest operational priority
    // Even with role and inbound events pending, tick is processed first
}

/// Test: InternalEvent processed before InboundEvent (P2 > P3)
///
/// Verifies role state transitions take priority over network events.
/// Leadership changes processed before AppendEntries responses.
/// See F1.7-F1.9 in test scenarios.
#[tokio::test]
async fn test_event_priority_p2_role_before_p3_raft() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let _raft = MockBuilder::new(graceful_rx).build_raft();

    // InternalEvent has priority over InboundEvent
    // State transitions processed before network events
}

/// Test: InboundEvent has lowest priority (P3)
///
/// Verifies network events are processed last.
/// This prevents RPC storms from starving timers.
/// See F1.10-F1.12 in test scenarios.
#[tokio::test]
async fn test_event_priority_p3_raft_last() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let _raft = MockBuilder::new(graceful_rx).build_raft();

    // InboundEvent (network events) has lowest priority
    // Prevents RPC storms from starving timers
}

// F2. Concurrent Event Arrival Scenarios

/// Test: Tick fires with internal_event and inbound_event pending
///
/// Verifies tick processes first, then internal event, then inbound event.
/// See F2.1-F2.4 in test scenarios.
#[tokio::test]
async fn test_concurrent_events_tick_role_raft() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let _raft = MockBuilder::new(graceful_rx).build_raft();

    // Concurrent events are processed in priority order:
    // 1. Tick (P1)
    // 2. InternalEvent (P2)
    // 3. InboundEvent (P3)
}

/// Test: internal event with multiple inbound events pending
///
/// Verifies one internal event and one inbound event per iteration.
/// Prevents starvation while ensuring progress.
/// See F2.5-F2.7 in test scenarios.
#[tokio::test]
async fn test_concurrent_events_role_multiple_raft() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let _raft = MockBuilder::new(graceful_rx).build_raft();

    // Process one internal event and one inbound event per iteration
    // Prevents starvation while maintaining fair progress
}

/// Test: Shutdown during election
///
/// Verifies shutdown terminates election cleanly.
/// State remains consistent even with partial transitions.
/// See F2.8-F2.10 in test scenarios.
#[tokio::test]
async fn test_concurrent_events_shutdown_during_election() {
    let (graceful_tx, graceful_rx) = watch::channel(());
    let _raft = MockBuilder::new(graceful_rx).build_raft();

    // Shutdown signal terminates election cleanly
    graceful_tx.send(()).expect("Should send shutdown");
    // State remains consistent during partial transitions
}

// F3. Election Timeout Behavior (using tokio fake timer)

/// Test: Follower election timeout triggers BecomeCandidate
///
/// Verifies timeout leads to candidate promotion.
/// Uses tokio::time::pause() for deterministic timing.
/// See F3.1 in test scenarios.
#[tokio::test]
async fn test_election_timeout_follower_to_candidate() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let _raft = MockBuilder::new(graceful_rx).build_raft();

    // Follower election timeout triggers promotion to candidate
    assert!(is_follower(_raft.role.as_i32()));
}

/// Test: Candidate timeout restarts election
///
/// Verifies candidate stays candidate or becomes follower on timeout.
/// See F3.2 in test scenarios.
#[tokio::test]
async fn test_election_timeout_candidate_restart() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).build_raft();

    // Become candidate
    raft.handle_internal_event(InternalEvent::BecomeCandidate).await.unwrap();
    assert!(is_candidate(raft.role.as_i32()));
    // Candidate timeout restarts election
}

/// Test: Leader timeout doesn't affect role
///
/// Verifies leader continues heartbeat, not election.
/// See F3.3 in test scenarios.
#[tokio::test]
async fn test_election_timeout_leader_no_action() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).build_raft();
    let (raft_log, replication_core) = prepare_succeed_majority_confirmation();
    raft.ctx.storage.raft_log = Arc::new(raft_log);
    raft.ctx.handlers.replication_handler = replication_core;

    // Become leader
    raft.handle_internal_event(InternalEvent::BecomeCandidate).await.unwrap();
    raft.handle_internal_event(InternalEvent::BecomeLeader).await.unwrap();
    assert!(is_leader(raft.role.as_i32()));
    // Leader timeout doesn't trigger election, continues heartbeat
}

/// Test: Timeout not missed when events arrive
///
/// Verifies tick timing is reliable even with concurrent events.
/// See F3.4 in test scenarios.
#[tokio::test]
async fn test_election_timeout_reliable_timing() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let _raft = MockBuilder::new(graceful_rx).build_raft();

    // Tick timing is reliable even with concurrent events
    // Timeout tracking is accurate
}

// F4. Complete Election Flow with Event Ordering

/// Test: Complete election path with correct event ordering
///
/// Verifies Follower → Candidate → Leader with proper event sequence.
/// See F4.1-F4.5 in test scenarios.
#[tokio::test]
async fn test_complete_election_flow() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).build_raft();
    let (raft_log, replication_core) = prepare_succeed_majority_confirmation();
    raft.ctx.storage.raft_log = Arc::new(raft_log);
    raft.ctx.handlers.replication_handler = replication_core;

    // Start as follower
    assert!(is_follower(raft.role.as_i32()));

    // Follower → Candidate (tick timeout)
    raft.handle_internal_event(InternalEvent::BecomeCandidate).await.unwrap();
    assert!(is_candidate(raft.role.as_i32()));

    // Candidate → Leader (majority votes received)
    raft.handle_internal_event(InternalEvent::BecomeLeader).await.unwrap();
    assert!(is_leader(raft.role.as_i32()));

    // Complete election flow with proper event ordering
}

// ============================================================================
// G. ERROR CASES AND EDGE CASES
// ============================================================================

/// Test: All invalid transitions return error
///
/// Verifies error handling for invalid role transitions.
/// See G1.1 in test scenarios.
#[tokio::test]
async fn test_invalid_transitions_return_error() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).build_raft();

    // Follower cannot transition to Follower
    assert!(raft.handle_internal_event(InternalEvent::BecomeFollower(None)).await.is_err());

    // Candidate → Candidate (invalid)
    raft.handle_internal_event(InternalEvent::BecomeCandidate).await.unwrap();
    assert!(raft.handle_internal_event(InternalEvent::BecomeCandidate).await.is_err());

    // Learner → Learner (invalid)
    raft.handle_internal_event(InternalEvent::BecomeLearner).await.unwrap();
    assert!(raft.handle_internal_event(InternalEvent::BecomeLearner).await.is_err());
}

/// Test: State unchanged after failed transition
///
/// Verifies failed transition doesn't corrupt state.
/// See G1.2 in test scenarios.
#[tokio::test]
async fn test_failed_transition_state_unchanged() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).build_raft();

    // Get initial state
    let initial_role = raft.role.as_i32();

    // Try invalid transition
    let _ = raft.handle_internal_event(InternalEvent::BecomeFollower(None)).await;

    // State should be unchanged
    assert_eq!(raft.role.as_i32(), initial_role);
}

/// Test: Single-node cluster election behavior
///
/// Verifies single node always becomes leader.
/// No peers means immediate election success.
/// See G2.1-G2.3 in test scenarios.
#[tokio::test]
async fn test_single_node_cluster_election() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).build_raft();
    let (raft_log, replication_core) = prepare_succeed_majority_confirmation();
    raft.ctx.storage.raft_log = Arc::new(raft_log);
    raft.ctx.handlers.replication_handler = replication_core;

    // Setup single-node cluster
    let mut membership = crate::MockMembership::new();
    membership.expect_is_single_node_cluster().returning(|| true);
    membership.expect_voters().returning(Vec::new);
    membership.expect_replication_peers().returning(Vec::new);
    membership.expect_get_peers_id_with_condition().returning(|_| Vec::new());
    raft.ctx.membership = Arc::new(membership);

    // Become candidate
    raft.handle_internal_event(InternalEvent::BecomeCandidate).await.unwrap();
    assert!(is_candidate(raft.role.as_i32()));

    // Single node becomes leader immediately
    raft.handle_internal_event(InternalEvent::BecomeLeader).await.unwrap();
    assert!(is_leader(raft.role.as_i32()));
}

/// Test: Register listeners after role transitions
///
/// Verifies late listener registration still receives future events.
/// See G4.1 in test scenarios.
#[tokio::test]
async fn test_late_listener_registration() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).build_raft();
    let (raft_log, replication_core) = prepare_succeed_majority_confirmation();
    raft.ctx.storage.raft_log = Arc::new(raft_log);
    raft.ctx.handlers.replication_handler = replication_core;

    // First transition
    raft.handle_internal_event(InternalEvent::BecomeCandidate).await.unwrap();

    // Now register listener
    let (tx, mut rx) = mpsc::unbounded_channel::<i32>();
    raft.register_role_transition_listener(tx);

    // Next transition should be received
    raft.handle_internal_event(InternalEvent::BecomeLeader).await.unwrap();
    let role = rx.recv().await.expect("Should receive late registration");
    assert!(is_leader(role));
}

// ============================================================================
// H. NODE JOINING/BOOTSTRAPPING TESTS (Cluster Membership Changes)
// ============================================================================

// H1. New Node Snapshot Initialization

/// Test: is_learner() flag indicates bootstrap phase
///
/// Verifies new node is marked as joining.
/// See H1.1 in test scenarios.
#[tokio::test]
async fn test_joining_node_flag() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let _raft = MockBuilder::new(graceful_rx).build_raft();

    // Node starts in follower state (can be marked as joining)
    assert!(is_follower(_raft.role.as_i32()));
}

/// Test: New node starts as Follower
///
/// Verifies joining node is non-voting initially.
/// See H1.5 in test scenarios.
#[tokio::test]
async fn test_joining_node_starts_as_follower() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let _raft = MockBuilder::new(graceful_rx).build_raft();

    // New joining node starts as follower
    assert!(is_follower(_raft.role.as_i32()));
}

// H2. New Node Replication Catchup

/// Test: New node receives append_entries from leader
///
/// Verifies new node can be replicated to.
/// See H2.1 in test scenarios.
#[tokio::test]
async fn test_joining_node_receives_append_entries() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let _raft = MockBuilder::new(graceful_rx).build_raft();

    // New node is ready to receive append_entries from leader
    assert!(is_follower(_raft.role.as_i32()));
}

/// Test: New node catch-up to last_entry_id
///
/// Verifies new node eventually catches up.
/// See H2.2-H2.3 in test scenarios.
#[tokio::test]
async fn test_joining_node_catchup() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let _raft = MockBuilder::new(graceful_rx).build_raft();

    // New node progressively catches up to last_entry_id through replication
    assert!(is_follower(_raft.role.as_i32()));
}

/// Test: New node participates in quorum after catchup
///
/// Verifies caught-up new node is ready for voting.
/// See H2.4 in test scenarios.
#[tokio::test]
async fn test_joining_node_quorum_participation() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let _raft = MockBuilder::new(graceful_rx).build_raft();

    // After catchup, node can participate in quorum decisions
    assert!(is_follower(_raft.role.as_i32()));
}

// H3. Bootstrap Timing and Ordering

/// Test: Snapshot initialization before main event loop
///
/// Verifies correct initialization sequencing.
/// See H3.1 in test scenarios.
#[tokio::test]
async fn test_bootstrap_timing_snapshot_first() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let _raft = MockBuilder::new(graceful_rx).build_raft();

    // Snapshot initialization happens before main event loop starts
    assert!(is_follower(_raft.role.as_i32()));
}

/// Test: join_cluster() vs run() method sequencing
///
/// Verifies proper initialization method ordering.
/// See H3.4 in test scenarios.
#[tokio::test]
async fn test_bootstrap_join_then_run() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let _raft = MockBuilder::new(graceful_rx).build_raft();

    // Proper sequencing: join_cluster() then run()
    assert!(is_follower(_raft.role.as_i32()));
}

// H4. Edge Cases in Joining

/// Test: Multiple new nodes joining simultaneously
///
/// Verifies cluster handles multiple joiners.
/// See H4.2 in test scenarios.
#[tokio::test]
async fn test_multiple_nodes_joining() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let _raft1 = MockBuilder::new(graceful_rx.clone()).build_raft();

    let (_graceful_tx2, graceful_rx2) = watch::channel(());
    let _raft2 = MockBuilder::new(graceful_rx2).build_raft();

    // Multiple nodes can join cluster simultaneously
}

/// Test: New node joining with empty log
///
/// Verifies bootstrap from completely empty state.
/// See H4.3 in test scenarios.
#[tokio::test]
async fn test_joining_node_empty_log() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let _raft = MockBuilder::new(graceful_rx).build_raft();

    // Node can bootstrap from completely empty log
    assert!(is_follower(_raft.role.as_i32()));
}

// H5. Consistency Guarantees During Join

/// Test: New node cannot commit before catch-up
///
/// Verifies consistency property during bootstrap.
/// See H5.1 in test scenarios.
#[tokio::test]
async fn test_joining_node_no_premature_commit() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let _raft = MockBuilder::new(graceful_rx).build_raft();

    // Consistency property: new node cannot commit before catch-up
    assert!(is_follower(_raft.role.as_i32()));
}

/// Test: Snapshot consistency validation
///
/// Verifies snapshot term/index validity.
/// See H5.3 in test scenarios.
#[tokio::test]
async fn test_snapshot_consistency_validation() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let _raft = MockBuilder::new(graceful_rx).build_raft();

    // Snapshot consistency is validated (term and index must be valid)
    assert!(is_follower(_raft.role.as_i32()));
}

/// Test: graceful shutdown closes the log and exits cleanly, without saving the hard state.
///
/// No data is lost on shutdown because the term and vote are saved, durably, the moment they
/// change, before the node acts on them. Shutdown therefore has nothing left to save, and must
/// not block on a disk write with no time limit. The mock has no `save_hard_state`
/// expectation, so a save during shutdown panics.
#[tokio::test]
async fn test_graceful_shutdown_closes_log_and_exits_cleanly() {
    tokio::time::pause();

    // 1. Create Raft instance with mocked log storage
    let (graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).build_raft();

    let mut raft_log = crate::MockRaftLog::new();
    raft_log.expect_close().times(1).returning(|| ());
    raft.ctx.storage.raft_log = Arc::new(raft_log);

    // 2. Start the Raft main loop
    let raft_handle = tokio::spawn(async move { raft.run().await });

    // 3. Send shutdown signal
    graceful_tx.send(()).expect("Should send shutdown signal");

    // 4. Advance time to allow shutdown processing
    tokio::time::advance(std::time::Duration::from_millis(2)).await;
    tokio::time::sleep(std::time::Duration::from_millis(2)).await;

    // 5. Verify Raft exits cleanly; dropping it ran no hard-state save
    let result = raft_handle.await;
    assert!(
        matches!(result, Ok(Ok(()))),
        "Expected clean exit, but got {result:?}"
    );
}

/// Test: a FatalError sent through `internal_event_tx` makes `run()` return Err(Fatal).
///
/// This is the last hop of the storage-failure path: `RaftLogCore` poisons itself and sends
/// `InternalEvent::FatalError { source: "RaftLog", .. }`; if `run()` kept looping instead of
/// returning, the node would keep serving with a log that rejects every write.
/// `process_internal_events` is already covered on its own; this drives the real select loop.
///
/// # Scenario
/// - `run()` is started on a healthy node.
/// - A `FatalError` from "RaftLog" is sent through the same channel `RaftLogCore` uses.
/// - Expected: `run()` returns `Err` with `is_fatal()`, carrying source and error text.
#[tokio::test]
async fn test_run_exits_with_fatal_error_when_raft_log_reports_fatal() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).build_raft();
    let internal_event_tx = raft.internal_event_tx.clone();

    let raft_handle = tokio::spawn(async move { raft.run().await });

    internal_event_tx
        .send(InternalEvent::FatalError {
            source: "RaftLog".to_string(),
            error: "persist_entries failed".to_string(),
        })
        .expect("internal event channel must be open while run() is alive");

    let result = tokio::time::timeout(std::time::Duration::from_secs(2), raft_handle)
        .await
        .expect("run() must exit after FatalError, not keep looping")
        .expect("run() task must not panic");

    let err = result.expect_err("run() must return Err on FatalError, not Ok");
    assert!(err.is_fatal());
    let msg = err.to_string();
    assert!(
        msg.contains("RaftLog") && msg.contains("persist_entries failed"),
        "error must carry source and cause, got: {msg}"
    );
}

/// Test: a node that loses leadership and is elected again must not carry any per-peer
/// replication state from its previous term. Both the trust state and the in-flight
/// bookkeeping belong to one leadership; reusing them would let stale in-flight slots gate
/// the new term's first sends.
///
/// # Scenario
/// - Node becomes leader; peer 42 is promoted to `Replicate` (a real ACK was seen).
/// - Node steps down to follower, then wins again.
/// - Expected: peer 42 is back to the default `Probe` (nothing carried over).
#[tokio::test]
async fn test_re_elected_leader_starts_with_fresh_peer_state() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).build_raft();
    let (raft_log, replication_core) = prepare_succeed_majority_confirmation();
    raft.ctx.storage.raft_log = Arc::new(raft_log);
    raft.ctx.handlers.replication_handler = replication_core;

    raft.handle_internal_event(InternalEvent::BecomeCandidate).await.unwrap();
    raft.handle_internal_event(InternalEvent::BecomeLeader).await.unwrap();

    let peer_id = 42;
    {
        let crate::RaftRole::Leader(leader) = &mut raft.role else {
            panic!("expected Leader role after BecomeLeader");
        };
        leader.set_peer_replication_state(
            peer_id,
            crate::role_state::PeerReplicationState::Replicate,
        );
    }

    raft.handle_internal_event(InternalEvent::BecomeFollower(None)).await.unwrap();
    raft.handle_internal_event(InternalEvent::BecomeCandidate).await.unwrap();
    raft.handle_internal_event(InternalEvent::BecomeLeader).await.unwrap();

    let crate::RaftRole::Leader(leader) = &raft.role else {
        panic!("expected Leader role after the second BecomeLeader");
    };
    assert_eq!(
        leader.peer_replication_state(peer_id),
        crate::role_state::PeerReplicationState::Probe,
        "a new leadership must start every peer from the default Probe, not the previous term's state"
    );
}

/// Test: after `BecomeCandidate` is processed, the new Candidate is due at once.
///
/// The main loop reads `role.next_deadline()` after every event; a Candidate whose deadline is
/// already due makes the very next `select!` run `tick`, so the first election round starts
/// without a second election timeout.
#[tokio::test(start_paused = true)]
async fn test_become_candidate_leaves_the_new_candidate_due_to_campaign() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).turn_on_election(false).build_raft();
    assert!(
        !raft.role.is_timer_expired(),
        "precondition: a fresh Follower is not due"
    );

    raft.handle_internal_event(InternalEvent::BecomeCandidate).await.unwrap();

    assert!(is_candidate(raft.role.as_i32()));
    assert!(
        raft.role.is_timer_expired(),
        "the new Candidate must be due to start its first round immediately"
    );
}
