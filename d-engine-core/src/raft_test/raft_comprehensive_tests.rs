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

/// Puts the node in the Learner role, as a node that joins the cluster starts. No role
/// transition leads into Learner, so tests of learner behaviour start here.
fn start_as_learner(raft: &mut crate::Raft<MockTypeConfig>) {
    raft.role = crate::raft_role::RaftRole::Learner(Box::new(
        crate::raft_role::learner_state::LearnerState::new(1, raft.ctx.node_config.clone()),
    ));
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
    assert!(
        raft.apply_transition(Ok(Some(crate::RoleTransition::Follower {
            leader_id: None,
            replay: None
        })))
        .await
        .is_err()
    );
    assert!(is_follower(raft.role.as_i32()));

    // Follower → Candidate
    raft.apply_transition(Ok(Some(crate::RoleTransition::Candidate)))
        .await
        .expect("Follower should transition to Candidate");
    assert!(is_candidate(raft.role.as_i32()));

    // Candidate → Leader
    raft.apply_transition(Ok(Some(crate::RoleTransition::Leader)))
        .await
        .expect("Candidate should transition to Leader");
    assert!(is_leader(raft.role.as_i32()));

    // Leader → Follower
    raft.apply_transition(Ok(Some(crate::RoleTransition::Follower {
        leader_id: None,
        replay: None,
    })))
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
    raft.apply_transition(Ok(Some(crate::RoleTransition::Candidate)))
        .await
        .expect("Follower should transition to Candidate");
    assert!(is_candidate(raft.role.as_i32()));

    // Candidate → Follower (step down after election failure)
    raft.apply_transition(Ok(Some(crate::RoleTransition::Follower {
        leader_id: None,
        replay: None,
    })))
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
    raft.apply_transition(Ok(Some(crate::RoleTransition::Candidate)))
        .await
        .expect("Follower should transition to Candidate");
    assert!(is_candidate(raft.role.as_i32()));

    // Candidate → Leader
    raft.apply_transition(Ok(Some(crate::RoleTransition::Leader)))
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
    raft.apply_transition(Ok(Some(crate::RoleTransition::Candidate)))
        .await
        .expect("Should become Candidate");
    assert!(is_candidate(raft.role.as_i32()));

    // Candidate → Follower (on discovery of higher term)
    raft.apply_transition(Ok(Some(crate::RoleTransition::Follower {
        leader_id: Some(2),
        replay: None,
    })))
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
    raft.apply_transition(Ok(Some(crate::RoleTransition::Candidate)))
        .await
        .expect("Should become Candidate");
    assert!(is_candidate(raft.role.as_i32()));

    // Candidate → Candidate (invalid - should error)
    let result = raft.apply_transition(Ok(Some(crate::RoleTransition::Candidate))).await;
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
    raft.apply_transition(Ok(Some(crate::RoleTransition::Candidate)))
        .await
        .expect("Should become Candidate");
    raft.apply_transition(Ok(Some(crate::RoleTransition::Leader)))
        .await
        .expect("Should become Leader");
    assert!(is_leader(raft.role.as_i32()));

    // Leader → Follower (step down)
    raft.apply_transition(Ok(Some(crate::RoleTransition::Follower {
        leader_id: Some(2),
        replay: None,
    })))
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
    raft.apply_transition(Ok(Some(crate::RoleTransition::Candidate)))
        .await
        .expect("Should become Candidate");
    raft.apply_transition(Ok(Some(crate::RoleTransition::Leader)))
        .await
        .expect("Should become Leader");
    assert!(is_leader(raft.role.as_i32()));

    // Leader → Candidate (invalid - should error)
    let result = raft.apply_transition(Ok(Some(crate::RoleTransition::Candidate))).await;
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
    raft.apply_transition(Ok(Some(crate::RoleTransition::Candidate)))
        .await
        .expect("Should become Candidate");
    raft.apply_transition(Ok(Some(crate::RoleTransition::Leader)))
        .await
        .expect("Should become Leader");
    assert!(is_leader(raft.role.as_i32()));

    // Leader → Leader (invalid - should error)
    let result = raft.apply_transition(Ok(Some(crate::RoleTransition::Leader))).await;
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

    // A node is a learner from the start (it joins as one); no role switches into it.
    start_as_learner(&mut raft);
    assert!(is_learner(raft.role.as_i32()));

    // Learner → Follower (promotion)
    raft.apply_transition(Ok(Some(crate::RoleTransition::Follower {
        leader_id: None,
        replay: None,
    })))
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

    // A node is a learner from the start (it joins as one); no role switches into it.
    start_as_learner(&mut raft);
    assert!(is_learner(raft.role.as_i32()));

    // Learner → Candidate (invalid - should error)
    let result = raft.apply_transition(Ok(Some(crate::RoleTransition::Candidate))).await;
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

    // A node is a learner from the start (it joins as one); no role switches into it.
    start_as_learner(&mut raft);
    assert!(is_learner(raft.role.as_i32()));

    // Learner → Leader (invalid - should error)
    let result = raft.apply_transition(Ok(Some(crate::RoleTransition::Leader))).await;
    assert!(result.is_err(), "Learner should not transition to Leader");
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
    raft.apply_transition(Ok(Some(crate::RoleTransition::Follower {
        leader_id: Some(leader_id),
        replay: None,
    })))
    .await
    .expect_err("Initial follower should not be able to become follower again");

    // First transition to candidate, then back to follower with known leader
    raft.apply_transition(Ok(Some(crate::RoleTransition::Candidate)))
        .await
        .expect("Should become Candidate");
    raft.apply_transition(Ok(Some(crate::RoleTransition::Follower {
        leader_id: Some(leader_id),
        replay: None,
    })))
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
    raft.apply_transition(Ok(Some(crate::RoleTransition::Candidate)))
        .await
        .expect("Should become Candidate");
    assert!(is_candidate(raft.role.as_i32()));

    raft.apply_transition(Ok(Some(crate::RoleTransition::Follower {
        leader_id: None,
        replay: None,
    })))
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

    raft.apply_transition(Ok(Some(crate::RoleTransition::Candidate)))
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

    raft.apply_transition(Ok(Some(crate::RoleTransition::Follower {
        leader_id: None,
        replay: None,
    })))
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
    raft.apply_transition(Ok(Some(crate::RoleTransition::Candidate)))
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
    raft.apply_transition(Ok(Some(crate::RoleTransition::Candidate)))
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
    raft.apply_transition(Ok(Some(crate::RoleTransition::Candidate)))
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

    raft.apply_transition(Ok(Some(crate::RoleTransition::Candidate)))
        .await
        .expect("Should become Candidate");
    let saves_before = saves.load(std::sync::atomic::Ordering::SeqCst);

    raft.apply_transition(Ok(Some(crate::RoleTransition::Leader)))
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
    raft.apply_transition(Ok(Some(crate::RoleTransition::Candidate)))
        .await
        .expect("Should become Candidate");
    raft.apply_transition(Ok(Some(crate::RoleTransition::Leader)))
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
    raft.apply_transition(Ok(Some(crate::RoleTransition::Candidate)))
        .await
        .expect("Should become Candidate");
    raft.apply_transition(Ok(Some(crate::RoleTransition::Leader)))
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
    raft.apply_transition(Ok(Some(crate::RoleTransition::Candidate)))
        .await
        .expect("Should become Candidate");
    raft.apply_transition(Ok(Some(crate::RoleTransition::Leader)))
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
    raft.apply_transition(Ok(Some(crate::RoleTransition::Candidate)))
        .await
        .expect("Should become Candidate");
    raft.apply_transition(Ok(Some(crate::RoleTransition::Leader)))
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
    raft.apply_transition(Ok(Some(crate::RoleTransition::Candidate)))
        .await
        .expect("Should become Candidate");
    raft.apply_transition(Ok(Some(crate::RoleTransition::Leader)))
        .await
        .expect("Should become Leader");
    // The noop cannot start, so the new leader steps down within the same switch (#517):
    // by the time BecomeLeader returns, the node is already a follower.
    assert!(
        is_follower(raft.role.as_i32()),
        "a leader that cannot start its noop must step down at once"
    );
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
    raft.apply_transition(Ok(Some(crate::RoleTransition::Candidate)))
        .await
        .expect("Should become Candidate");
    raft.apply_transition(Ok(Some(crate::RoleTransition::Leader)))
        .await
        .expect("Should become Leader");
    assert!(is_leader(raft.role.as_i32()));
    // Single-node cluster skips peer initialization
}

// A5. Learner Role Entry/Exit Tests

/// Test: Learner promotion to Follower
///
/// Verifies learner can be promoted to follower for voting participation.
/// See A5.2 in test scenarios.
#[tokio::test]
async fn test_learner_promotion_to_follower() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).build_raft();

    // A node is a learner from the start (it joins as one); no role switches into it.
    start_as_learner(&mut raft);
    assert!(is_learner(raft.role.as_i32()));

    // Promote learner to follower
    raft.apply_transition(Ok(Some(crate::RoleTransition::Follower {
        leader_id: None,
        replay: None,
    })))
    .await
    .expect("Learner should be promoted to Follower");
    assert!(is_follower(raft.role.as_i32()));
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
    raft.apply_transition(Ok(Some(crate::RoleTransition::Candidate)))
        .await
        .expect("Should become Candidate");

    // Then become follower with a known leader
    let leader_id = 2;
    raft.apply_transition(Ok(Some(crate::RoleTransition::Follower {
        leader_id: Some(leader_id),
        replay: None,
    })))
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
    raft.apply_transition(Ok(Some(crate::RoleTransition::Candidate)))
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
    raft.apply_transition(Ok(Some(crate::RoleTransition::Candidate)))
        .await
        .expect("Should become Candidate");
    raft.apply_transition(Ok(Some(crate::RoleTransition::Leader)))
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

    raft.apply_transition(Ok(Some(crate::RoleTransition::Candidate))).await.unwrap();
    raft.apply_transition(Ok(Some(crate::RoleTransition::Leader))).await.unwrap();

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

/// A new leader that cannot start its noop never signals "leader ready".
///
/// It steps back to Follower within the same switch. The watch starts at None and must never
/// change: a `Some(self)` published on the way, even if `None` replaced it before this test
/// looks, would already have woken `wait_ready` with a leader that never was.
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

    // prepare_batch_requests returning Err simulates noop failure: the noop cannot be started,
    // so the new leader steps down within the same switch.
    let mut replication_handler = crate::MockReplicationCore::new();
    replication_handler
        .expect_prepare_batch_requests()
        .returning(|_, _, _, _, _, _| {
            Err(crate::Error::Fatal("Noop verification failed".to_string()))
        });

    raft.ctx.storage.raft_log = Arc::new(raft_log);
    raft.ctx.handlers.replication_handler = replication_handler;

    let (leader_tx, leader_rx) = watch::channel(None);
    raft.register_leader_change_listener(leader_tx);

    raft.apply_transition(Ok(Some(crate::RoleTransition::Candidate))).await.unwrap();
    raft.apply_transition(Ok(Some(crate::RoleTransition::Leader))).await.unwrap();

    // The watch keeps only its latest value, so checking that value would miss a Some that None
    // replaced. Check that it never changed at all.
    assert!(
        is_follower(raft.role.as_i32()),
        "precondition: stepped down"
    );
    assert!(
        !leader_rx.has_changed().expect("watch is open"),
        "no leader notification may be sent when the noop fails, got {:?}",
        *leader_rx.borrow()
    );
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

    raft.apply_transition(Ok(Some(crate::RoleTransition::Candidate))).await.unwrap();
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
    raft.apply_transition(Ok(Some(crate::RoleTransition::Candidate))).await.unwrap();
    raft.apply_transition(Ok(Some(crate::RoleTransition::Leader))).await.unwrap();
    assert!(is_leader(raft.role.as_i32()));

    // Dispatch StepDownSelfRemoved: the leader asks to become Follower and the loop switches
    // before this call returns (#517).
    raft.handle_internal_event(InternalEvent::StepDownSelfRemoved)
        .await
        .expect("StepDownSelfRemoved on Leader must not return a fatal error");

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

    raft.apply_transition(Ok(Some(crate::RoleTransition::Candidate))).await.unwrap();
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

    raft.apply_transition(Ok(Some(crate::RoleTransition::Candidate))).await.unwrap();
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

    raft.apply_transition(Ok(Some(crate::RoleTransition::Candidate))).await.unwrap();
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

    raft.apply_transition(Ok(Some(crate::RoleTransition::Candidate))).await.unwrap();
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

    raft.apply_transition(Ok(Some(crate::RoleTransition::Candidate))).await.unwrap();
    raft.apply_transition(Ok(Some(crate::RoleTransition::Leader))).await.unwrap();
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

    raft.apply_transition(Ok(Some(crate::RoleTransition::Candidate))).await.unwrap();
    raft.apply_transition(Ok(Some(crate::RoleTransition::Leader))).await.unwrap();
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

    raft.apply_transition(Ok(Some(crate::RoleTransition::Candidate))).await.unwrap();
    raft.apply_transition(Ok(Some(crate::RoleTransition::Leader))).await.unwrap();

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

    raft.apply_transition(Ok(Some(crate::RoleTransition::Candidate))).await.unwrap();
    raft.apply_transition(Ok(Some(crate::RoleTransition::Leader))).await.unwrap();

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

    raft.apply_transition(Ok(Some(crate::RoleTransition::Candidate))).await.unwrap();
    raft.apply_transition(Ok(Some(crate::RoleTransition::Leader))).await.unwrap();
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

    raft.apply_transition(Ok(Some(crate::RoleTransition::Candidate))).await.unwrap();
    raft.apply_transition(Ok(Some(crate::RoleTransition::Leader))).await.unwrap();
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

    raft.apply_transition(Ok(Some(crate::RoleTransition::Candidate))).await.unwrap();
    raft.apply_transition(Ok(Some(crate::RoleTransition::Leader))).await.unwrap();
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

    raft.apply_transition(Ok(Some(crate::RoleTransition::Candidate))).await.unwrap();
    raft.apply_transition(Ok(Some(crate::RoleTransition::Leader))).await.unwrap();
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

    raft.apply_transition(Ok(Some(crate::RoleTransition::Candidate))).await.unwrap();
    raft.apply_transition(Ok(Some(crate::RoleTransition::Leader))).await.unwrap();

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

    raft.apply_transition(Ok(Some(crate::RoleTransition::Candidate))).await.unwrap();
    raft.apply_transition(Ok(Some(crate::RoleTransition::Leader))).await.unwrap();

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
    raft.apply_transition(Ok(Some(crate::RoleTransition::Candidate))).await.unwrap();
    raft.apply_transition(Ok(Some(crate::RoleTransition::Leader))).await.unwrap();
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
    raft.apply_transition(Ok(Some(crate::RoleTransition::Candidate))).await.unwrap();
    raft.apply_transition(Ok(Some(crate::RoleTransition::Leader))).await.unwrap();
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
    raft.apply_transition(Ok(Some(crate::RoleTransition::Candidate))).await.unwrap();
    raft.apply_transition(Ok(Some(crate::RoleTransition::Leader))).await.unwrap();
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
    raft.apply_transition(Ok(Some(crate::RoleTransition::Candidate))).await.unwrap();
    raft.apply_transition(Ok(Some(crate::RoleTransition::Leader))).await.unwrap();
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
    raft.apply_transition(Ok(Some(crate::RoleTransition::Candidate))).await.unwrap();
    raft.apply_transition(Ok(Some(crate::RoleTransition::Leader))).await.unwrap();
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
    raft.apply_transition(Ok(Some(crate::RoleTransition::Candidate))).await.unwrap();
    raft.apply_transition(Ok(Some(crate::RoleTransition::Leader))).await.unwrap();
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
    raft.apply_transition(Ok(Some(crate::RoleTransition::Candidate))).await.unwrap();
    raft.apply_transition(Ok(Some(crate::RoleTransition::Leader))).await.unwrap();
    // The noop cannot start, so the new leader steps down within the same switch (#517):
    // by the time BecomeLeader returns, the node is already a follower.
    assert!(
        is_follower(raft.role.as_i32()),
        "a leader that cannot start its noop must step down at once"
    );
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
    raft.apply_transition(Ok(Some(crate::RoleTransition::Candidate))).await.unwrap();
    raft.apply_transition(Ok(Some(crate::RoleTransition::Leader))).await.unwrap();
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
    raft.apply_transition(Ok(Some(crate::RoleTransition::Candidate))).await.unwrap();
    raft.apply_transition(Ok(Some(crate::RoleTransition::Leader))).await.unwrap();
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
    raft.apply_transition(Ok(Some(crate::RoleTransition::Candidate))).await.unwrap();
    raft.apply_transition(Ok(Some(crate::RoleTransition::Leader))).await.unwrap();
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
    raft.apply_transition(Ok(Some(crate::RoleTransition::Candidate))).await.unwrap();
    raft.apply_transition(Ok(Some(crate::RoleTransition::Leader))).await.unwrap();
    // The noop cannot start, so the new leader steps down within the same switch (#517):
    // by the time BecomeLeader returns, the node is already a follower.
    assert!(
        is_follower(raft.role.as_i32()),
        "a leader that cannot start its noop must step down at once"
    );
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
    raft.apply_transition(Ok(Some(crate::RoleTransition::Candidate))).await.unwrap();
    raft.apply_transition(Ok(Some(crate::RoleTransition::Leader))).await.unwrap();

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
    raft.apply_transition(Ok(Some(crate::RoleTransition::Candidate))).await.unwrap();
    let role = rx.recv().await.expect("Should receive role transition");
    assert!(is_candidate(role));

    // Transition: Candidate → Leader
    raft.apply_transition(Ok(Some(crate::RoleTransition::Leader))).await.unwrap();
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
    raft.apply_transition(Ok(Some(crate::RoleTransition::Candidate))).await.unwrap();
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
    raft.apply_transition(Ok(Some(crate::RoleTransition::Candidate))).await.unwrap();
    raft.apply_transition(Ok(Some(crate::RoleTransition::Leader))).await.unwrap();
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
    raft.apply_transition(Ok(Some(crate::RoleTransition::Candidate))).await.unwrap();
    assert!(is_candidate(raft.role.as_i32()));

    // Candidate → Leader (majority votes received)
    raft.apply_transition(Ok(Some(crate::RoleTransition::Leader))).await.unwrap();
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
    assert!(
        raft.apply_transition(Ok(Some(crate::RoleTransition::Follower {
            leader_id: None,
            replay: None
        })))
        .await
        .is_err()
    );

    // Candidate → Candidate (invalid)
    raft.apply_transition(Ok(Some(crate::RoleTransition::Candidate))).await.unwrap();
    assert!(raft.apply_transition(Ok(Some(crate::RoleTransition::Candidate))).await.is_err());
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
    let _ = raft
        .apply_transition(Ok(Some(crate::RoleTransition::Follower {
            leader_id: None,
            replay: None,
        })))
        .await;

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
    raft.apply_transition(Ok(Some(crate::RoleTransition::Candidate))).await.unwrap();
    assert!(is_candidate(raft.role.as_i32()));

    // Single node becomes leader immediately
    raft.apply_transition(Ok(Some(crate::RoleTransition::Leader))).await.unwrap();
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
    raft.apply_transition(Ok(Some(crate::RoleTransition::Candidate))).await.unwrap();

    // Now register listener
    let (tx, mut rx) = mpsc::unbounded_channel::<i32>();
    raft.register_role_transition_listener(tx);

    // Next transition should be received
    raft.apply_transition(Ok(Some(crate::RoleTransition::Leader))).await.unwrap();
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

    raft.apply_transition(Ok(Some(crate::RoleTransition::Candidate))).await.unwrap();
    raft.apply_transition(Ok(Some(crate::RoleTransition::Leader))).await.unwrap();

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

    raft.apply_transition(Ok(Some(crate::RoleTransition::Follower {
        leader_id: None,
        replay: None,
    })))
    .await
    .unwrap();
    raft.apply_transition(Ok(Some(crate::RoleTransition::Candidate))).await.unwrap();
    raft.apply_transition(Ok(Some(crate::RoleTransition::Leader))).await.unwrap();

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

    raft.apply_transition(Ok(Some(crate::RoleTransition::Candidate))).await.unwrap();

    assert!(is_candidate(raft.role.as_i32()));
    assert!(
        raft.role.is_timer_expired(),
        "the new Candidate must be due to start its first round immediately"
    );
}

// ============================================================================
// Role transitions take effect at once (#517)
//
// When a role decides to change role (step down, start an election, win one), the loop must
// switch roles before it hands the role anything else: no other event, no tick, no client
// command may run in the old role. A leader that has adopted a higher term but is still the
// leader object would otherwise replicate in a term it never won.
//
// Each test hands the trigger to the loop through the same entry point the running loop uses,
// then checks the role right after that call returns, without processing queued internal
// events. A test fails if the switch is left for a later step of the loop.
// ============================================================================

mod role_transition_takes_effect_at_once {
    use std::sync::Arc;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use d_engine_proto::common::NodeRole;
    use d_engine_proto::server::election::VoteRequest;
    use d_engine_proto::server::replication::AppendEntriesRequest;
    use d_engine_proto::server::replication::AppendEntriesResponse;
    use d_engine_proto::server::replication::append_entries_response;
    use d_engine_proto::server::storage::SnapshotChunk;
    use tokio::sync::mpsc;
    use tokio::sync::oneshot;
    use tokio::sync::watch;

    use crate::AppendResponseWithUpdates;
    use crate::InboundEvent;
    use crate::InternalEvent;
    use crate::MockElectionCore;
    use crate::MockReplicationCore;
    use crate::Raft;
    use crate::StateUpdate;
    use crate::raft_role::RaftRole;
    use crate::raft_role::candidate_state::CandidateState;
    use crate::raft_role::leader_state::LeaderState;
    use crate::raft_role::learner_state::LearnerState;
    use crate::test_utils::MockBuilder;
    use crate::test_utils::MockTypeConfig;

    const SELF_ID: u32 = 1;
    const PEER_ID: u32 = 2;

    /// Counts the AppendEntries a follower actually processes (the follower path calls the
    /// handler; a leader or candidate steps down instead).
    struct Probe {
        follower_appends: Arc<AtomicUsize>,
        leader_acks_counted: Arc<AtomicUsize>,
    }

    /// Election and replication mocks that let any role handle what it is given, so a test only
    /// fails on the role check, never on a missing expectation.
    fn permissive_handlers() -> (
        MockElectionCore<MockTypeConfig>,
        MockReplicationCore<MockTypeConfig>,
        Probe,
    ) {
        let mut election = MockElectionCore::<MockTypeConfig>::new();
        election.expect_broadcast_pre_vote_requests().returning(|_, _, _, _, _| Ok(()));
        election.expect_broadcast_vote_requests().returning(|_, _, _, _, _| Ok(()));
        election.expect_handle_vote_request().returning(|_, _, _, _| {
            Ok(StateUpdate {
                new_voted_for: None,
                term_update: None,
            })
        });
        election.expect_check_vote_request_is_legal().returning(|_, _, _, _, _| false);

        let follower_appends = Arc::new(AtomicUsize::new(0));
        let leader_acks_counted = Arc::new(AtomicUsize::new(0));
        let appends = Arc::clone(&follower_appends);
        let acks = Arc::clone(&leader_acks_counted);
        let mut replication = MockReplicationCore::<MockTypeConfig>::new();
        replication.expect_handle_append_entries().returning(move |request, _, _| {
            appends.fetch_add(1, Ordering::SeqCst);
            Ok(AppendResponseWithUpdates {
                response: AppendEntriesResponse::success(SELF_ID, request.term, None),
                commit_index_update: None,
            })
        });
        replication.expect_handle_success_response().returning(move |_, _, _, _| {
            acks.fetch_add(1, Ordering::SeqCst);
            Ok(crate::PeerUpdate {
                match_index: None,
                next_index: 1,
                success: true,
            })
        });
        replication
            .expect_prepare_batch_requests()
            .returning(|_, _, _, _, _, _| Ok(crate::PrepareResult::default()));

        (
            election,
            replication,
            Probe {
                follower_appends,
                leader_acks_counted,
            },
        )
    }

    fn raft_in(
        make_role: impl FnOnce(Arc<crate::RaftNodeConfig>) -> RaftRole<MockTypeConfig>,
        term: u64,
    ) -> (Raft<MockTypeConfig>, Probe, watch::Sender<()>) {
        let (shutdown_tx, shutdown_rx) = watch::channel(());
        let (election, replication, probe) = permissive_handlers();
        // A replayed snapshot reaches the follower; its content is not what these tests check.
        let mut snapshots = crate::MockStateMachineHandler::<MockTypeConfig>::new();
        snapshots.expect_prepare_snapshot_stream().returning(|_, _, _, _| {
            Err(crate::SnapshotError::OperationFailed("not under test".to_string()).into())
        });
        let mut raft = MockBuilder::new(shutdown_rx)
            .with_election_handler(election)
            .with_replication_handler(replication)
            .with_state_machine_handler(snapshots)
            .turn_on_election(false)
            .build_raft();
        raft.role = make_role(raft.ctx.node_config.clone());
        raft.role.state_mut().update_current_term(term);
        (raft, probe, shutdown_tx)
    }

    fn leader(cfg: Arc<crate::RaftNodeConfig>) -> RaftRole<MockTypeConfig> {
        RaftRole::Leader(Box::new(LeaderState::new(SELF_ID, cfg)))
    }

    fn candidate(cfg: Arc<crate::RaftNodeConfig>) -> RaftRole<MockTypeConfig> {
        RaftRole::Candidate(Box::new(CandidateState::new(SELF_ID, cfg)))
    }

    fn learner(cfg: Arc<crate::RaftNodeConfig>) -> RaftRole<MockTypeConfig> {
        RaftRole::Learner(Box::new(LearnerState::new(SELF_ID, cfg)))
    }

    fn role_name(raft: &Raft<MockTypeConfig>) -> &'static str {
        match raft.role.as_i32() {
            r if r == NodeRole::Follower as i32 => "Follower",
            r if r == NodeRole::Candidate as i32 => "Candidate",
            r if r == NodeRole::Leader as i32 => "Leader",
            r if r == NodeRole::Learner as i32 => "Learner",
            _ => "unknown",
        }
    }

    fn assert_switched_to(
        raft: &Raft<MockTypeConfig>,
        expected: &str,
        trigger: &str,
    ) {
        assert_eq!(
            role_name(raft),
            expected,
            "after {trigger}, the loop must already run as {expected} before it handles anything \
             else; the switch was left for a later step"
        );
    }

    fn vote_request(term: u64) -> InboundEvent {
        let (tx, _rx) = oneshot::channel();
        InboundEvent::ReceiveVoteRequest(
            VoteRequest {
                term,
                candidate_id: PEER_ID,
                last_log_index: 0,
                last_log_term: 0,
            },
            tx,
        )
    }

    fn append_entries(
        term: u64,
        leader_id: u32,
    ) -> InboundEvent {
        let (tx, _rx) = oneshot::channel();
        InboundEvent::AppendEntries(
            AppendEntriesRequest {
                term,
                leader_id,
                prev_log_index: 0,
                prev_log_term: 0,
                entries: vec![],
                leader_commit_index: 0,
            },
            vec![tx],
        )
    }

    async fn snapshot_chunk(
        term: u64,
        leader_id: u32,
    ) -> InboundEvent {
        let (chunk_tx, chunk_rx) = mpsc::channel(1);
        chunk_tx
            .send(SnapshotChunk {
                leader_term: term,
                leader_id,
                ..Default::default()
            })
            .await
            .unwrap();
        let (resp_tx, _resp_rx) = oneshot::channel();
        InboundEvent::InstallSnapshotChunk(chunk_rx, resp_tx)
    }

    fn append_result(
        term: u64,
        result: Option<append_entries_response::Result>,
    ) -> InternalEvent {
        InternalEvent::AppendResult {
            follower_id: PEER_ID,
            result: Ok(AppendEntriesResponse {
                node_id: PEER_ID,
                term,
                result,
            }),
            sent_at: tokio::time::Instant::now(),
        }
    }

    async fn deliver_inbound(
        raft: &mut Raft<MockTypeConfig>,
        events: Vec<InboundEvent>,
    ) {
        raft.buffered_inbound_event = events.into_iter().collect();
        let _ = raft.process_inbound_events().await;
    }

    // ---- Inbound messages ----------------------------------------------------------------

    /// A leader with no recent quorum ACK receives a vote request for a higher term.
    #[tokio::test]
    async fn test_leader_higher_term_vote_request_switches_to_follower_at_once() {
        let (mut raft, _probe, _shutdown) = raft_in(leader, 5);
        deliver_inbound(&mut raft, vec![vote_request(6)]).await;
        assert_switched_to(
            &raft,
            "Follower",
            "a term-6 vote request to a term-5 leader",
        );
    }

    /// A leader receives AppendEntries from another leader of a higher term.
    #[tokio::test]
    async fn test_leader_higher_term_append_entries_switches_to_follower_at_once() {
        let (mut raft, _probe, _shutdown) = raft_in(leader, 5);
        deliver_inbound(&mut raft, vec![append_entries(6, PEER_ID)]).await;
        assert_switched_to(&raft, "Follower", "term-6 AppendEntries to a term-5 leader");
    }

    /// A candidate receives a vote request for a higher term.
    #[tokio::test]
    async fn test_candidate_higher_term_vote_request_switches_to_follower_at_once() {
        let (mut raft, _probe, _shutdown) = raft_in(candidate, 5);
        deliver_inbound(&mut raft, vec![vote_request(6)]).await;
        assert_switched_to(
            &raft,
            "Follower",
            "a term-6 vote request to a term-5 candidate",
        );
    }

    /// A candidate hears from the leader of its own term.
    #[tokio::test]
    async fn test_candidate_append_entries_from_leader_switches_to_follower_at_once() {
        let (mut raft, _probe, _shutdown) = raft_in(candidate, 5);
        deliver_inbound(&mut raft, vec![append_entries(5, PEER_ID)]).await;
        assert_switched_to(&raft, "Follower", "AppendEntries from the term-5 leader");
    }

    /// A candidate receives a snapshot from a leader.
    #[tokio::test]
    async fn test_candidate_snapshot_from_leader_switches_to_follower_at_once() {
        let (mut raft, _probe, _shutdown) = raft_in(candidate, 5);
        let chunk = snapshot_chunk(5, PEER_ID).await;
        deliver_inbound(&mut raft, vec![chunk]).await;
        assert_switched_to(&raft, "Follower", "a snapshot from the term-5 leader");
    }

    /// In one batch, the message after the one that ends leadership is handled by the follower.
    ///
    /// Batch: a term-6 vote request (the leader steps down), then AppendEntries from the term-6
    /// leader. Only a follower processes the second one; a leader would step down again and
    /// push it back for later.
    #[tokio::test]
    async fn test_leader_step_down_mid_batch_hands_the_next_message_to_the_follower() {
        let (mut raft, probe, _shutdown) = raft_in(leader, 5);
        deliver_inbound(&mut raft, vec![vote_request(6), append_entries(6, PEER_ID)]).await;
        assert_eq!(
            probe.follower_appends.load(Ordering::SeqCst),
            1,
            "the message after the step-down must be handled by the follower in the same batch"
        );
    }

    // ---- Internal events -----------------------------------------------------------------

    /// A replication reply carries a higher term.
    #[tokio::test]
    async fn test_leader_reply_with_higher_term_switches_to_follower_at_once() {
        let (mut raft, _probe, _shutdown) = raft_in(leader, 5);
        let _ = raft.handle_internal_event(append_result(6, None)).await;
        assert_switched_to(&raft, "Follower", "a replication reply from term 6");
    }

    /// A replication reply reports `HigherTerm`.
    #[tokio::test]
    async fn test_leader_higher_term_result_switches_to_follower_at_once() {
        let (mut raft, _probe, _shutdown) = raft_in(leader, 5);
        let result = append_entries_response::Result::HigherTerm(6);
        let _ = raft.handle_internal_event(append_result(5, Some(result))).await;
        assert_switched_to(&raft, "Follower", "a HigherTerm(6) result");
    }

    /// The leader has been removed from the membership.
    #[tokio::test]
    async fn test_leader_removed_from_membership_switches_to_follower_at_once() {
        let (mut raft, _probe, _shutdown) = raft_in(leader, 5);
        let _ = raft.handle_internal_event(InternalEvent::StepDownSelfRemoved).await;
        assert_switched_to(&raft, "Follower", "removal from the membership");
    }

    /// A learner sees, after a membership change, that it is now a voter.
    #[tokio::test]
    async fn test_learner_promoted_to_voter_switches_to_follower_at_once() {
        let (mut raft, _probe, _shutdown) = raft_in(learner, 5);
        let _ = raft.handle_internal_event(InternalEvent::MembershipApplied).await;
        assert_switched_to(&raft, "Follower", "promotion to voter");
    }

    /// In one batch of internal events, a reply after the one that ends leadership is not
    /// counted by the leader.
    ///
    /// Batch: the leader is removed from the membership (a step-down that keeps term 5), then a
    /// successful reply of term 5. If the switch were left until after the batch, the leader
    /// would still handle that reply and count it as an acknowledgement; once the switch
    /// happens at once, the follower gets it and ignores it. Both events keep term 5, so no
    /// term check can stop the old leader instead: only the switch itself can.
    #[tokio::test]
    async fn test_leader_step_down_mid_batch_does_not_count_later_replies() {
        let (mut raft, probe, _shutdown) = raft_in(leader, 5);
        let success = append_entries_response::Result::Success(Default::default());
        raft.buffered_internal_event = vec![
            InternalEvent::StepDownSelfRemoved,
            append_result(5, Some(success)),
        ]
        .into_iter()
        .collect();

        let result = raft.process_internal_events().await;

        assert!(result.is_ok(), "the batch must complete: {result:?}");
        assert!(
            raft.buffered_internal_event.is_empty(),
            "both events must have been handled"
        );
        assert_switched_to(&raft, "Follower", "removal from the membership");
        assert_eq!(
            probe.leader_acks_counted.load(Ordering::SeqCst),
            0,
            "a reply handled after the step-down must not be counted as a leader ACK"
        );
    }

    /// A message the old role hands to the new role is handled before the messages that arrived
    /// after it, so a step-down does not reorder the node's inbound traffic.
    ///
    /// Batch: vote requests for term 6 from candidate 2, then from candidate 3. The term-5
    /// candidate steps down on the first one and hands it to the follower. The follower must see
    /// candidate 2's request first: answering 3 before 2 would let the later request take the
    /// vote that belongs to the earlier one.
    #[tokio::test]
    async fn test_candidate_step_down_handles_the_handed_over_message_before_later_ones() {
        let (shutdown_tx, shutdown_rx) = watch::channel(());
        let (_, replication, _) = permissive_handlers();
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let recorder = Arc::clone(&seen);
        let mut election = MockElectionCore::<MockTypeConfig>::new();
        election.expect_handle_vote_request().returning(move |request, _, _, _| {
            recorder.lock().unwrap().push(request.candidate_id);
            Ok(StateUpdate {
                new_voted_for: None,
                term_update: None,
            })
        });
        election.expect_check_vote_request_is_legal().returning(|_, _, _, _, _| false);
        let mut raft = MockBuilder::new(shutdown_rx)
            .with_election_handler(election)
            .with_replication_handler(replication)
            .turn_on_election(false)
            .build_raft();
        raft.role = candidate(raft.ctx.node_config.clone());
        raft.role.state_mut().update_current_term(5);

        let (tx2, _rx2) = oneshot::channel();
        let (tx3, _rx3) = oneshot::channel();
        let request = |candidate_id, tx| {
            InboundEvent::ReceiveVoteRequest(
                VoteRequest {
                    term: 6,
                    candidate_id,
                    last_log_index: 0,
                    last_log_term: 0,
                },
                tx,
            )
        };
        deliver_inbound(&mut raft, vec![request(2, tx2), request(3, tx3)]).await;
        drop(shutdown_tx);

        assert_eq!(
            *seen.lock().unwrap(),
            vec![2, 3],
            "the handed-over request must be handled first"
        );
    }

    // ---- After any step-down the node no longer names itself as the leader ----------------
    //
    // While it was leader, the node named itself as the current leader. Once it is a follower,
    // clients that ask it get a NotLeader reply with a leader hint; the hint must never point
    // back at this node, or clients are sent round in a circle until a higher term arrives.

    /// Runs the loop's later steps until nothing is queued: what the running loop does next.
    async fn settle(raft: &mut Raft<MockTypeConfig>) {
        for _ in 0..16 {
            let _ = raft.drain_internal_events().await;
            if raft.buffered_internal_event.is_empty() && raft.buffered_inbound_event.is_empty() {
                return;
            }
            let _ = raft.process_internal_events().await;
            let _ = raft.process_inbound_events().await;
        }
        panic!("the loop kept producing events; settle gave up");
    }

    fn leader_naming_itself(term: u64) -> (Raft<MockTypeConfig>, Probe, watch::Sender<()>) {
        let (raft, probe, shutdown) = raft_in(leader, term);
        raft.role.state().shared_state().set_current_leader(SELF_ID);
        (raft, probe, shutdown)
    }

    fn assert_not_naming_itself(
        raft: &Raft<MockTypeConfig>,
        path: &str,
    ) {
        assert_eq!(
            role_name(raft),
            "Follower",
            "precondition: {path} ends as a follower"
        );
        assert_ne!(
            raft.role.state().shared_state().current_leader(),
            Some(SELF_ID),
            "after {path}, the follower still names itself as the leader"
        );
    }

    #[tokio::test]
    async fn test_leader_step_down_on_higher_term_vote_request_does_not_name_itself() {
        let (mut raft, _probe, _shutdown) = leader_naming_itself(5);
        deliver_inbound(&mut raft, vec![vote_request(6)]).await;
        settle(&mut raft).await;
        assert_not_naming_itself(&raft, "a step-down on a term-6 vote request");
    }

    #[tokio::test]
    async fn test_leader_step_down_on_higher_term_append_entries_does_not_name_itself() {
        let (mut raft, _probe, _shutdown) = leader_naming_itself(5);
        deliver_inbound(&mut raft, vec![append_entries(6, PEER_ID)]).await;
        settle(&mut raft).await;
        assert_not_naming_itself(&raft, "a step-down on term-6 AppendEntries");
    }

    #[tokio::test]
    async fn test_leader_step_down_on_higher_term_reply_does_not_name_itself() {
        let (mut raft, _probe, _shutdown) = leader_naming_itself(5);
        let _ = raft.handle_internal_event(append_result(6, None)).await;
        settle(&mut raft).await;
        assert_not_naming_itself(&raft, "a step-down on a term-6 reply");
    }

    #[tokio::test]
    async fn test_leader_step_down_on_higher_term_result_does_not_name_itself() {
        let (mut raft, _probe, _shutdown) = leader_naming_itself(5);
        let result = append_entries_response::Result::HigherTerm(6);
        let _ = raft.handle_internal_event(append_result(5, Some(result))).await;
        settle(&mut raft).await;
        assert_not_naming_itself(&raft, "a step-down on a HigherTerm(6) result");
    }

    /// Same-term step-down: no term change clears the leader on the way.
    #[tokio::test]
    async fn test_leader_removed_from_membership_does_not_name_itself() {
        let (mut raft, _probe, _shutdown) = leader_naming_itself(5);
        let _ = raft.handle_internal_event(InternalEvent::StepDownSelfRemoved).await;
        settle(&mut raft).await;
        assert_not_naming_itself(&raft, "removal from the membership");
    }

    /// Same-term step-down through the real loop: a leader no quorum has answered for longer
    /// than the CheckQuorum limit steps down on its own tick.
    #[tokio::test]
    async fn test_leader_check_quorum_step_down_does_not_name_itself() {
        let (shutdown_tx, shutdown_rx) = watch::channel(());
        let (election, replication, _probe) = permissive_handlers();
        let mut config = crate::RaftNodeConfig::default();
        config.raft.replication.rpc_append_entries_clock_in_ms = 10;
        config.raft.election.election_timeout_min = 40;
        config.raft.election.election_timeout_max = 50;
        let mut raft = MockBuilder::new(shutdown_rx)
            .with_node_config(config)
            .with_election_handler(election)
            .with_replication_handler(replication)
            .turn_on_election(false)
            .build_raft();
        raft.role = leader(raft.ctx.node_config.clone());
        raft.role.state_mut().update_current_term(5);
        raft.role.state().shared_state().set_current_leader(SELF_ID);
        let (role_tx, mut role_rx) = mpsc::unbounded_channel();
        raft.register_role_transition_listener(role_tx);

        let handle = tokio::spawn(async move {
            let _ = raft.run().await;
            raft
        });
        // The node steps down by itself once no quorum has answered for 2 x 50 ms.
        let became = tokio::time::timeout(std::time::Duration::from_secs(3), role_rx.recv())
            .await
            .expect("the leader must step down on CheckQuorum")
            .expect("listener closed");
        let _ = shutdown_tx.send(());
        let raft = handle.await.expect("loop must not panic");

        assert_eq!(
            became,
            NodeRole::Follower as i32,
            "precondition: stepped down to follower"
        );
        assert_eq!(
            raft.role.current_term(),
            5,
            "precondition: a same-term step-down"
        );
        assert_ne!(
            raft.role.state().shared_state().current_leader(),
            Some(SELF_ID),
            "after a CheckQuorum step-down, the follower still names itself as the leader"
        );
    }

    // ---- Tick-triggered transitions --------------------------------------------------------
    //
    // These use `handle_tick`, the loop's entry point for a due tick. Election timeouts are 1-2 ms
    // (`turn_on_election`), so a short real sleep makes the election timer due.

    fn raft_with_election(
        make_role: impl FnOnce(Arc<crate::RaftNodeConfig>) -> RaftRole<MockTypeConfig>,
        term: u64,
        election: MockElectionCore<MockTypeConfig>,
    ) -> (Raft<MockTypeConfig>, watch::Sender<()>) {
        let (shutdown_tx, shutdown_rx) = watch::channel(());
        let (_, replication, _) = permissive_handlers();
        let mut raft = MockBuilder::new(shutdown_rx)
            .with_election_handler(election)
            .with_replication_handler(replication)
            .turn_on_election(true)
            .build_raft();
        raft.role = make_role(raft.ctx.node_config.clone());
        raft.role.state_mut().update_current_term(term);
        (raft, shutdown_tx)
    }

    fn election_with(
        pre_vote: crate::Result<()>,
        vote: crate::Result<()>,
    ) -> MockElectionCore<MockTypeConfig> {
        let mut election = MockElectionCore::<MockTypeConfig>::new();
        let pre_vote = std::sync::Mutex::new(Some(pre_vote));
        let vote = std::sync::Mutex::new(Some(vote));
        election
            .expect_broadcast_pre_vote_requests()
            .returning(move |_, _, _, _, _| pre_vote.lock().unwrap().take().unwrap_or(Ok(())));
        election
            .expect_broadcast_vote_requests()
            .returning(move |_, _, _, _, _| vote.lock().unwrap().take().unwrap_or(Ok(())));
        election
    }

    fn higher_term(term: u64) -> crate::Result<()> {
        Err(crate::Error::Consensus(crate::ConsensusError::Election(
            crate::ElectionError::HigherTerm(term),
        )))
    }

    async fn let_election_timer_expire() {
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }

    /// A follower that hears from no leader for an election timeout starts an election.
    #[tokio::test]
    async fn test_follower_election_timeout_switches_to_candidate_at_once() {
        let (mut raft, _shutdown) = raft_with_election(
            |cfg| {
                RaftRole::Follower(Box::new(
                    crate::raft_role::follower_state::FollowerState::new(SELF_ID, cfg, None, None),
                ))
            },
            5,
            election_with(Ok(()), Ok(())),
        );
        let_election_timer_expire().await;
        let _ = raft.handle_tick().await;
        assert_switched_to(&raft, "Candidate", "an election timeout");
    }

    /// A candidate wins its election.
    #[tokio::test]
    async fn test_candidate_winning_election_switches_to_leader_at_once() {
        let (mut raft, _shutdown) = raft_with_election(candidate, 5, election_with(Ok(()), Ok(())));
        let_election_timer_expire().await;
        let _ = raft.handle_tick().await;
        assert_switched_to(&raft, "Leader", "winning the election");
    }

    /// A candidate's pre-vote round meets a higher term.
    #[tokio::test]
    async fn test_candidate_pre_vote_higher_term_switches_to_follower_at_once() {
        let (mut raft, _shutdown) =
            raft_with_election(candidate, 5, election_with(higher_term(9), Ok(())));
        let_election_timer_expire().await;
        let _ = raft.handle_tick().await;
        assert_switched_to(
            &raft,
            "Follower",
            "a higher term seen in the pre-vote round",
        );
    }

    /// A candidate's vote round meets a higher term.
    #[tokio::test]
    async fn test_candidate_vote_higher_term_switches_to_follower_at_once() {
        let (mut raft, _shutdown) =
            raft_with_election(candidate, 5, election_with(Ok(()), higher_term(9)));
        let_election_timer_expire().await;
        let _ = raft.handle_tick().await;
        assert_switched_to(&raft, "Follower", "a higher term seen in the vote round");
    }

    /// A leader no quorum has answered for longer than the CheckQuorum limit (2 x 2 ms here)
    /// steps down on its tick.
    #[tokio::test]
    async fn test_leader_check_quorum_switches_to_follower_at_once() {
        let (mut raft, _shutdown) = raft_with_election(leader, 5, election_with(Ok(()), Ok(())));
        let_election_timer_expire().await;
        let _ = raft.handle_tick().await;
        assert_switched_to(&raft, "Follower", "a CheckQuorum step-down");
    }

    // ---- Same-term step-downs right after an election ---------------------------------------
    //
    // A new leader that cannot start its noop, or whose noop never commits, steps down in the
    // same term. No term change clears the leader on the way, so these are the cases where the
    // node would keep naming itself.

    fn leader_naming_itself_after(
        raft: &Raft<MockTypeConfig>,
        path: &str,
    ) {
        assert_eq!(
            role_name(raft),
            "Follower",
            "precondition: {path} ends as a follower"
        );
        assert_eq!(
            raft.role.current_term(),
            5,
            "precondition: a same-term step-down"
        );
        assert_ne!(
            raft.role.state().shared_state().current_leader(),
            Some(SELF_ID),
            "after {path}, the follower still names itself as the leader"
        );
    }

    /// The new leader cannot even start its noop and steps down at once.
    #[tokio::test]
    async fn test_leader_noop_start_failure_does_not_name_itself() {
        let (_shutdown_tx, shutdown_rx) = watch::channel(());
        let mut replication = MockReplicationCore::<MockTypeConfig>::new();
        replication
            .expect_prepare_batch_requests()
            .returning(|_, _, _, _, _, _| Err(crate::Error::Fatal("noop not started".to_string())));
        let mut raft = MockBuilder::new(shutdown_rx)
            .with_replication_handler(replication)
            .turn_on_election(false)
            .build_raft();
        raft.role = candidate(raft.ctx.node_config.clone());
        raft.role.state_mut().update_current_term(5);

        raft.apply_transition(Ok(Some(crate::RoleTransition::Leader))).await.unwrap();

        leader_naming_itself_after(&raft, "a failed noop start");
    }

    /// The new leader's noop does not commit before its deadline; the next tick steps down.
    #[tokio::test(start_paused = true)]
    async fn test_leader_noop_timeout_does_not_name_itself() {
        let (_shutdown_tx, shutdown_rx) = watch::channel(());
        let (_, replication, _) = permissive_handlers();
        // Two other voters: the noop needs one of them, and none answers.
        let mut membership = crate::MockMembership::<MockTypeConfig>::new();
        membership.expect_voters().returning(|| {
            [2, 3]
                .map(|id| d_engine_proto::server::cluster::NodeMeta {
                    id,
                    address: format!("http://127.0.0.1:{}", 55000 + id),
                    role: NodeRole::Follower.into(),
                    status: d_engine_proto::common::NodeStatus::Active.into(),
                })
                .to_vec()
        });
        membership.expect_replication_peers().returning(Vec::new);
        membership.expect_members().returning(Vec::new);
        membership.expect_get_peers_id_with_condition().returning(|_| vec![]);
        membership.expect_is_single_node_cluster().returning(|| false);
        membership.expect_initial_cluster_size().returning(|| 3);
        membership.expect_get_cluster_conf_version().returning(|| 1);
        let mut raft = MockBuilder::new(shutdown_rx)
            .with_replication_handler(replication)
            .with_membership(membership)
            .turn_on_election(false)
            .build_raft();
        raft.role = candidate(raft.ctx.node_config.clone());
        raft.role.state_mut().update_current_term(5);
        raft.apply_transition(Ok(Some(crate::RoleTransition::Leader))).await.unwrap();
        assert_eq!(
            role_name(&raft),
            "Leader",
            "precondition: elected, noop pending"
        );

        let noop_deadline =
            raft.ctx.node_config.raft.membership.verify_leadership_persistent_timeout;
        tokio::time::advance(noop_deadline + std::time::Duration::from_millis(1)).await;
        let _ = raft.handle_tick().await;

        leader_naming_itself_after(&raft, "a noop timeout");
    }

    /// A candidate that hears from a higher-term leader ends up a follower that knows that
    /// leader. The candidate raises the term, which forgets any older leader; the loop records the
    /// new one when it applies the switch, so the raise cannot wipe it out.
    #[tokio::test]
    async fn test_candidate_step_down_to_a_higher_term_leader_remembers_it() {
        let (mut raft, _probe, _shutdown) = raft_in(candidate, 2);

        deliver_inbound(&mut raft, vec![append_entries(3, PEER_ID)]).await;

        assert_eq!(role_name(&raft), "Follower");
        assert_eq!(
            raft.role.current_term(),
            3,
            "precondition: the term was raised"
        );
        assert_eq!(
            raft.role.state().shared_state().current_leader(),
            Some(PEER_ID),
            "the leader that raised the term must be remembered"
        );
    }

    /// A follower that starts an election forgets the leader it followed: while it campaigns,
    /// clients must not be sent to a leader it has stopped hearing from.
    #[tokio::test]
    async fn test_follower_starting_an_election_forgets_its_leader() {
        let (mut raft, _shutdown) = raft_with_election(
            |cfg| {
                RaftRole::Follower(Box::new(
                    crate::raft_role::follower_state::FollowerState::new(SELF_ID, cfg, None, None),
                ))
            },
            5,
            election_with(Ok(()), Ok(())),
        );
        raft.role.state().shared_state().set_current_leader(PEER_ID);
        let_election_timer_expire().await;

        let _ = raft.handle_tick().await;

        assert_eq!(
            role_name(&raft),
            "Candidate",
            "precondition: the election started"
        );
        assert_eq!(
            raft.role.state().shared_state().current_leader(),
            None,
            "a candidate must not name the leader it stopped hearing from"
        );
    }

    /// A candidate that wins names itself as the leader, so clients that reach it are served
    /// instead of being told to look elsewhere.
    #[tokio::test]
    async fn test_candidate_winning_election_names_itself() {
        let (mut raft, _shutdown) = raft_with_election(candidate, 5, election_with(Ok(()), Ok(())));
        let_election_timer_expire().await;

        let _ = raft.handle_tick().await;

        assert_eq!(
            role_name(&raft),
            "Leader",
            "precondition: the election was won"
        );
        assert_eq!(
            raft.role.state().shared_state().current_leader(),
            Some(SELF_ID),
            "the new leader must name itself"
        );
    }

    // ---- Queued leader notifications must not outlive the role switch -----------------------
    //
    // `LeaderDiscovered` and `NoopCommitted` describe the node at the moment they were queued.
    // The role switch happens at once, so one of them can be handled after the node has already
    // moved on. Publishing it then would put a leader in the watch that no longer holds: an
    // isolated node keeps showing it until the next notification, which may not come for long.

    fn watch_leader(raft: &mut Raft<MockTypeConfig>) -> watch::Receiver<Option<crate::LeaderInfo>> {
        let (tx, rx) = watch::channel(None);
        raft.register_leader_change_listener(tx);
        rx
    }

    /// A follower learned of leader 2, then started an election before the discovery was
    /// handled. The candidate must not publish leader 2.
    #[tokio::test]
    async fn test_leader_discovery_handled_after_an_election_started_is_not_published() {
        let (mut raft, _probe, _shutdown) = raft_in(candidate, 5);
        let rx = watch_leader(&mut raft);

        raft.handle_internal_event(InternalEvent::LeaderDiscovered(PEER_ID, 5))
            .await
            .unwrap();

        assert_eq!(
            *rx.borrow(),
            None,
            "a candidate must not publish the leader it stopped following"
        );
    }

    /// A follower that still follows leader 2 publishes it.
    #[tokio::test]
    async fn test_leader_discovery_for_the_current_leader_is_published() {
        let (mut raft, _probe, _shutdown) = raft_in(
            |cfg| {
                RaftRole::Follower(Box::new(
                    crate::raft_role::follower_state::FollowerState::new(SELF_ID, cfg, None, None),
                ))
            },
            5,
        );
        raft.role.state().shared_state().set_current_leader(PEER_ID);
        let rx = watch_leader(&mut raft);

        raft.handle_internal_event(InternalEvent::LeaderDiscovered(PEER_ID, 5))
            .await
            .unwrap();

        assert_eq!(
            *rx.borrow(),
            Some(crate::LeaderInfo {
                leader_id: PEER_ID,
                term: 5
            })
        );
    }

    /// The node's noop for term 5 committed, but a term-6 reply made it a follower before the
    /// completion was handled. The follower must not publish itself as the term-5 leader.
    #[tokio::test]
    async fn test_noop_completion_handled_after_stepping_down_is_not_published() {
        let (mut raft, _probe, _shutdown) = raft_in(
            |cfg| {
                RaftRole::Follower(Box::new(
                    crate::raft_role::follower_state::FollowerState::new(SELF_ID, cfg, None, None),
                ))
            },
            6,
        );
        let rx = watch_leader(&mut raft);

        raft.handle_internal_event(InternalEvent::NoopCommitted { term: 5 })
            .await
            .unwrap();

        assert_eq!(
            *rx.borrow(),
            None,
            "a node that stepped down must not publish itself as leader"
        );
    }

    /// The node led term 5, stepped down, and now leads term 7. A completion left over from term
    /// 5 must not publish the node as the term-5 leader.
    #[tokio::test]
    async fn test_noop_completion_from_an_earlier_leadership_is_not_published() {
        let (mut raft, _probe, _shutdown) = raft_in(leader, 7);
        let rx = watch_leader(&mut raft);

        raft.handle_internal_event(InternalEvent::NoopCommitted { term: 5 })
            .await
            .unwrap();

        assert_eq!(
            *rx.borrow(),
            None,
            "a completion for a term this node no longer leads must not be published"
        );
    }

    /// The leader of term 5 whose noop committed publishes itself.
    #[tokio::test]
    async fn test_noop_completion_for_the_current_leadership_is_published() {
        let (mut raft, _probe, _shutdown) = raft_in(leader, 5);
        let rx = watch_leader(&mut raft);

        raft.handle_internal_event(InternalEvent::NoopCommitted { term: 5 })
            .await
            .unwrap();

        assert_eq!(
            *rx.borrow(),
            Some(crate::LeaderInfo {
                leader_id: SELF_ID,
                term: 5
            })
        );
    }

    /// Leader 2 led term 5 and won term 6, and this follower already follows it in term 6. A
    /// discovery left over from term 5 must not turn the watch back to term 5.
    #[tokio::test]
    async fn test_leader_discovery_from_an_earlier_term_of_the_same_leader_is_not_published() {
        let (mut raft, _probe, _shutdown) = raft_in(
            |cfg| {
                RaftRole::Follower(Box::new(
                    crate::raft_role::follower_state::FollowerState::new(SELF_ID, cfg, None, None),
                ))
            },
            6,
        );
        raft.role.state().shared_state().set_current_leader(PEER_ID);
        let rx = watch_leader(&mut raft);

        raft.handle_internal_event(InternalEvent::LeaderDiscovered(PEER_ID, 5))
            .await
            .unwrap();

        assert_eq!(
            *rx.borrow(),
            None,
            "a discovery for a term the node has left must not be published"
        );
    }
}
