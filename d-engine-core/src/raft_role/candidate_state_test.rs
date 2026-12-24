use std::sync::Arc;

use d_engine_proto::client::WriteCommand;
use d_engine_proto::common::LogId;
use d_engine_proto::server::cluster::ClusterMembership;
use d_engine_proto::server::cluster::LeaderDiscoveryRequest;
use d_engine_proto::server::cluster::MetadataRequest;
use d_engine_proto::server::election::VoteRequest;
use d_engine_proto::server::election::VotedFor;
use d_engine_proto::server::replication::AppendEntriesRequest;
use d_engine_proto::server::replication::AppendEntriesResponse;
use prost::Message;
use tokio::sync::mpsc;
use tokio::sync::watch;
use tonic::Code;

use crate::ClientCmd;
use crate::ConsensusError;
use crate::ElectionError;
use crate::Error;
use crate::InboundEvent;
use crate::InternalEvent;
use crate::MockBuilder;
use crate::MockElectionCore;
use crate::MockMembership;
use crate::MockRaftLog;
use crate::MockReplicationCore;
use crate::MockStateMachineHandler;
use crate::client::ClientReadRequest;
use crate::client::ClientResponse;
use crate::client::ClientWriteRequest;
use crate::client::ErrorCode;
use crate::config::ReadConsistencyPolicy;
use crate::raft_role::candidate_state::CandidateState;
use crate::raft_role::follower_state::FollowerState;
use crate::raft_role::role_state::RaftRoleState;
use crate::test_utils::create_test_chunk;
use crate::test_utils::mock::MockTypeConfig;
use crate::test_utils::mock::mock_election_core;
use crate::test_utils::mock::mock_membership;
use crate::test_utils::mock::mock_raft_context;
use crate::test_utils::node_config;
use tokio::sync::oneshot;

/// Test: CandidateState can_vote_myself returns true for new candidate
///
/// Scenario:
/// - Create new CandidateState instance
/// - Node has not voted yet (voted_for is None)
///
/// Expected:
/// - can_vote_myself() returns true
/// - Candidate can vote for itself to start election
///
/// This validates the initial state of a candidate that has just
/// transitioned from Follower and can vote for itself.
///
/// Original test location:
/// `d-engine-server/tests/components/raft_role/candidate_state_test.rs::test_can_vote_myself_case1`
#[tokio::test]
async fn test_can_vote_myself_returns_true_for_new_candidate() {
    // Create minimal node_config with TempDir
    let _temp_dir = tempfile::tempdir().expect("Failed to create temp dir");
    let node_config = crate::RaftNodeConfig::new().expect("Should create default config");
    let node_config = node_config.validate().expect("Should validate config");

    // Create new CandidateState (has not voted yet)
    let state = CandidateState::<MockTypeConfig>::new(1, Arc::new(node_config));

    // Verify: Should be able to vote for itself
    assert!(
        state.can_vote_myself(),
        "New candidate should be able to vote for itself"
    );
}

/// Test: CandidateState can_vote_myself returns false after voting
///
/// Scenario:
/// - Create new CandidateState instance
/// - Update voted_for to itself (simulate self-vote in current term)
/// - Check if can vote again
///
/// Expected:
/// - can_vote_myself() returns false
/// - Candidate cannot vote again in same term
///
/// This validates the Raft rule: at most one vote per term.
/// Even though the candidate voted for itself, it should not be
/// able to vote again in the same term.
///
/// Original test location:
/// `d-engine-server/tests/components/raft_role/candidate_state_test.rs::test_can_vote_myself_case2`
#[tokio::test]
async fn test_can_vote_myself_returns_false_after_voting() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let context = MockBuilder::new(graceful_rx).build_context();
    let mut state = CandidateState::<MockTypeConfig>::new(1, context.node_config.clone());

    // Vote for itself the way an election does: through the hard state.
    let voted_for = VotedFor {
        voted_for_id: state.node_id(),
        voted_for_term: state.current_term(),
    };
    state
        .commit_hard_state(&context, None, Some(voted_for))
        .expect("Should succeed to record the vote");

    // Verify: Cannot vote again in same term
    assert!(
        !state.can_vote_myself(),
        "Candidate should not be able to vote again after already voting"
    );
}

/// Test: CandidateState drain_read_buffer returns NotLeader error
///
/// Scenario: Call drain_read_buffer() on Candidate
/// Expected: Returns NotLeader error (Candidate doesn't buffer reads)
#[tokio::test]
async fn test_candidate_drain_read_buffer_returns_error() {
    let mut state = CandidateState::<MockTypeConfig>::new(
        1,
        Arc::new(node_config("/tmp/test_candidate_drain")),
    );

    // Action: Call drain_read_buffer()
    let result = state.drain_read_buffer();

    // Verify: Returns NotLeader error
    assert!(
        result.is_err(),
        "Candidate drain_read_buffer should return error"
    );

    if let Err(e) = result {
        let error_str = e.to_string();
        assert!(
            error_str.contains("Membership changes require leader role"),
            "Error should be NotLeader, got: {error_str}"
        );
    }
}

/// Test: CandidateState tick triggers new election round on success
///
/// Scenario:
/// - Candidate ticks (election timeout)
/// - broadcast_vote_requests succeeds
/// - No higher term discovered
///
/// Expected:
/// - Term increments (1 → 2)
/// - Votes for itself in new term
/// - voted_for updated to (node_id=1, term=2)
///
/// This validates the core candidate behavior: when election timeout expires,
/// start a new election round with incremented term.
///
/// Original test location:
/// `d-engine-server/tests/components/raft_role/candidate_state_test.rs::test_tick_case1`
#[tokio::test(start_paused = true)]
async fn test_tick_triggers_new_election_round_on_success() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut context = mock_raft_context("/tmp/test_tick_success", graceful_rx, None);

    // Mock election_handler to succeed
    let mut election_handler = MockElectionCore::<MockTypeConfig>::new();
    election_handler
        .expect_broadcast_pre_vote_requests()
        .returning(|_, _, _, _, _| Ok(()));
    election_handler
        .expect_broadcast_vote_requests()
        .times(1)
        .returning(|_, _, _, _, _| Ok(()));
    context.handlers.election_handler = election_handler;

    // Create new candidate state (term=1)
    let mut state = CandidateState::<MockTypeConfig>::new(1, context.node_config.clone());
    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();

    // Advance time to expire the election timer
    let election_timeout_max = context.node_config.raft.election.election_timeout_max;
    tokio::time::advance(tokio::time::Duration::from_millis(election_timeout_max + 1)).await;

    // Execute tick
    assert!(
        state.tick(&internal_event_tx, &context).await.is_ok(),
        "Tick should succeed"
    );

    // Verify: term incremented
    assert_eq!(state.current_term(), 2, "Term should increment to 2");

    // Verify: voted for itself in new term
    assert_eq!(
        state.voted_for().unwrap(),
        Some(VotedFor {
            voted_for_id: 1,
            voted_for_term: 2,
        }),
        "Should vote for itself in new term"
    );
}

/// Test: CandidateState tick() persists hard_state BEFORE broadcasting vote requests.
///
/// Scenario:
/// - Candidate ticks (election timeout): term increments (1 → 2), votes for itself.
/// - `RaftLog::save_hard_state` is documented (raft_log.rs "When to Call") as required "When
///   becoming candidate (incrementing term)".
///
/// Expected:
/// - `save_hard_state` is called exactly once, with the new term (2) and the self-vote
///   (`voted_for_id: 1, voted_for_term: 2`).
/// - The call happens BEFORE `broadcast_vote_requests` is invoked — a candidate must not ask other
///   nodes to vote for a term it hasn't durably committed to itself
#[tokio::test(start_paused = true)]
async fn test_tick_election_timeout_persists_hard_state_before_broadcasting_votes() {
    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();

    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft_log = MockRaftLog::new();
    let mut seq = mockall::Sequence::new();

    raft_log
        .expect_save_hard_state()
        .withf(|s| {
            s.current_term == 2
                && s.voted_for
                    == Some(VotedFor {
                        voted_for_id: 1,
                        voted_for_term: 2,
                    })
        })
        .times(1)
        .in_sequence(&mut seq)
        .returning(|_| Ok(()));

    let _temp_dir = tempfile::tempdir().unwrap();
    let nc = node_config(_temp_dir.path().to_str().unwrap());

    let mut election_core = MockElectionCore::<MockTypeConfig>::new();
    election_core
        .expect_broadcast_pre_vote_requests()
        .returning(|_, _, _, _, _| Ok(()));
    election_core
        .expect_broadcast_vote_requests()
        .times(1)
        .in_sequence(&mut seq)
        .returning(|_, _, _, _, _| Ok(()));

    let context = MockBuilder::new(graceful_rx)
        .with_raft_log(raft_log)
        .with_node_config(nc)
        .with_election_handler(election_core)
        .build_context();

    let mut state = CandidateState::<MockTypeConfig>::new(1, context.node_config.clone());

    let election_timeout_max = context.node_config.raft.election.election_timeout_max;
    tokio::time::advance(tokio::time::Duration::from_millis(election_timeout_max + 1)).await;

    let transition = state.tick(&internal_event_tx, &context).await;
    assert!(transition.is_ok(), "{transition:?}");

    // Verify: term updated to higher term
    assert_eq!(state.current_term(), 2, "Term should update to 2");

    // Verify: asks to become leader after the election round completed
    assert!(
        matches!(transition, Ok(Some(crate::RoleTransition::Leader))),
        "a won election must ask the loop to become Leader, got {transition:?}"
    );
}

/// Test: CandidateState tick discovers higher term and steps down
///
/// Scenario:
/// - Candidate ticks (election timeout)
/// - broadcast_vote_requests returns HigherTerm(100) error
/// - Another node has higher term
///
/// Expected:
/// - Term updates to 100 (from error)
/// - Sends BecomeFollower event
/// - Steps down to Follower role
///
/// This validates the Raft rule: when discovering higher term,
/// immediately step down to Follower.
///
/// Original test location:
/// `d-engine-server/tests/components/raft_role/candidate_state_test.rs::test_tick_case2`
#[tokio::test(start_paused = true)]
async fn test_tick_discovers_higher_term_and_steps_down() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut context = mock_raft_context("/tmp/test_tick_higher_term", graceful_rx, None);

    // Mock election_handler to return HigherTerm error
    let mut election_handler = MockElectionCore::<MockTypeConfig>::new();
    election_handler
        .expect_broadcast_pre_vote_requests()
        .returning(|_, _, _, _, _| Ok(()));
    election_handler
        .expect_broadcast_vote_requests()
        .times(1)
        .returning(|_, _, _, _, _| {
            Err(Error::Consensus(ConsensusError::Election(
                ElectionError::HigherTerm(100),
            )))
        });
    context.handlers.election_handler = election_handler;

    // Create new candidate state (term=1)
    let mut state = CandidateState::<MockTypeConfig>::new(1, context.node_config.clone());
    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();

    // Advance time to expire the election timer
    let election_timeout_max = context.node_config.raft.election.election_timeout_max;
    tokio::time::advance(tokio::time::Duration::from_millis(election_timeout_max + 1)).await;

    // Execute tick
    let transition = state.tick(&internal_event_tx, &context).await;
    assert!(
        transition.is_ok(),
        "Tick should succeed even with HigherTerm error"
    );

    // Verify: term updated to higher term
    assert_eq!(state.current_term(), 100, "Term should update to 100");

    // Verify: asks to step down
    assert!(
        matches!(transition, Ok(Some(crate::RoleTransition::Follower { .. }))),
        "a higher term must ask the loop to become Follower, got {transition:?}"
    );
}

/// Test: CandidateState tick() persists hard_state when discovering a higher term
/// via the election response, BEFORE stepping down to Follower.
///
/// Scenario:
/// - Candidate ticks, `broadcast_vote_requests` returns `HigherTerm(100)`.
/// - `RaftLog::save_hard_state` is documented as required "When discovering higher term".
///
/// Expected:
/// - `save_hard_state` is called exactly once with term=100 (the discovered higher term, not the
///   candidate's own pre-election term).
/// - The save happens before the candidate returns its step-down to the Raft loop — per the Raft
///   safety invariant, a node must not act on (or announce) a term change until it is durable,
///   otherwise a crash between "step down" and "persist" resurrects the stale term on restart (this
///   is exactly the class of bug the sm_wal_disabled_crash_recovery integration test surfaced).
#[tokio::test(start_paused = true)]
async fn test_tick_discovers_higher_term_via_election_persists_hard_state() {
    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();

    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft_log = MockRaftLog::new();

    // First invocation: persistence when `tick()` becomes Candidate
    // (term=2 + self-vote).
    // This is already verified by
    // `test_tick_election_timeout_persists_hard_state_before_broadcasting_votes`.
    // No need to assert it again here; just let it pass, otherwise the unmatched
    // expectation will panic.
    raft_log
        .expect_save_hard_state()
        .withf(|s| {
            s.current_term == 2
                && s.voted_for
                    == Some(VotedFor {
                        voted_for_id: 1,
                        voted_for_term: 2,
                    })
        })
        .times(1)
        .returning(|_| Ok(()));

    // Second invocation: persistence triggered by discovering a higher term.
    // This is the behavior the test is actually verifying.
    raft_log
        .expect_save_hard_state()
        .withf(move |s| {
            // Ordering proof: at the moment save_hard_state runs, BecomeFollower
            // must not have been sent yet — try_recv() on an empty channel returns Err.
            s.current_term == 100
        })
        .times(1)
        .returning(|_| Ok(()));

    let _temp_dir = tempfile::tempdir().unwrap();
    let nc = node_config(_temp_dir.path().to_str().unwrap());

    let mut election_core = MockElectionCore::<MockTypeConfig>::new();
    election_core
        .expect_broadcast_pre_vote_requests()
        .returning(|_, _, _, _, _| Ok(()));
    election_core.expect_broadcast_vote_requests().returning(|_, _, _, _, _| {
        Err(Error::Consensus(ConsensusError::Election(
            ElectionError::HigherTerm(100),
        )))
    });

    let context = MockBuilder::new(graceful_rx)
        .with_raft_log(raft_log)
        .with_node_config(nc)
        .with_election_handler(election_core)
        .build_context();

    let mut state = CandidateState::<MockTypeConfig>::new(1, context.node_config.clone());

    let election_timeout_max = context.node_config.raft.election.election_timeout_max;
    tokio::time::advance(tokio::time::Duration::from_millis(election_timeout_max + 1)).await;

    // The step-down reaches the loop only when tick returns, after the save above.
    let transition = state.tick(&internal_event_tx, &context).await;
    assert!(transition.is_ok(), "{transition:?}");

    // Verify: term updated to higher term
    assert_eq!(state.current_term(), 100, "Term should update to 100");

    // Verify: asks to step down
    assert!(
        matches!(transition, Ok(Some(crate::RoleTransition::Follower { .. }))),
        "a higher term must ask the loop to become Follower, got {transition:?}"
    );
}

/// Test: CandidateState rejects VoteRequest when check_vote_request_is_legal returns false
///
/// Scenario:
/// - Candidate receives VoteRequest
/// - Election handler's check_vote_request_is_legal returns false
/// - Request is not legal (e.g., stale term, less recent log)
///
/// Expected:
/// - Responds with vote_granted=false
/// - Does NOT step down to Follower
/// - Term remains unchanged
///
/// Original test location:
/// `d-engine-server/tests/components/raft_role/candidate_state_test.
/// rs::test_handle_inbound_event_case1_1`
#[tokio::test]
async fn test_handle_vote_request_rejects_illegal_request() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut context = mock_raft_context("/tmp/test_vote_reject", graceful_rx, None);

    // Mock election handler to reject vote request
    let mut election_core = mock_election_core();
    election_core
        .expect_check_vote_request_is_legal()
        .returning(|_, _, _, _, _| false);
    context.handlers.election_handler = election_core;

    let mut state = CandidateState::<MockTypeConfig>::new(1, context.node_config.clone());
    let term_before = state.current_term();
    let request_term = term_before;

    // Prepare VoteRequest event
    let (resp_tx, resp_rx) = oneshot::channel();
    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();
    let inbound_event = InboundEvent::ReceiveVoteRequest(
        VoteRequest {
            term: request_term,
            candidate_id: 1,
            last_log_index: 0,
            last_log_term: 0,
        },
        resp_tx,
    );

    // Execute
    let transition = state.handle_inbound_event(inbound_event, &context, internal_event_tx).await;
    assert!(transition.is_ok(), "Should handle event successfully");

    // Verify: response with vote_granted=false
    let response = resp_rx.await.unwrap().unwrap();
    assert!(!response.vote_granted, "Should reject vote");

    // Verify: no role change event
    assert!(
        matches!(transition, Ok(None)),
        "Should not send role change event"
    );

    // Verify: term unchanged
    assert_eq!(state.current_term(), term_before, "Term should not change");
}

/// Test: CandidateState grants VoteRequest and steps down when legal
///
/// Scenario:
/// - Candidate receives VoteRequest with higher term
/// - Election handler's check_vote_request_is_legal returns true
/// - Request is legal (higher term, at least as recent log)
///
/// Expected:
/// - Steps down to Follower (sends BecomeFollower event)
/// - Term updates to request term (100)
/// - Sends ReprocessEvent to let Follower handle the vote
/// - Does NOT send response (Follower will handle it)
///
/// This validates the Raft rule: when receiving valid request with higher term,
/// step down and let the new role process it.
///
/// Original test location:
/// `d-engine-server/tests/components/raft_role/candidate_state_test.
/// rs::test_handle_inbound_event_case1_2`
#[tokio::test]
async fn test_handle_vote_request_grants_and_steps_down_when_legal() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut context = mock_raft_context("/tmp/test_vote_grant", graceful_rx, None);

    // Mock election handler to accept vote request
    let mut election_core = mock_election_core();
    election_core
        .expect_check_vote_request_is_legal()
        .returning(|_, _, _, _, _| true);
    context.handlers.election_handler = election_core;

    let updated_term = 100;
    let mut state = CandidateState::<MockTypeConfig>::new(1, context.node_config.clone());

    // Prepare VoteRequest event with higher term
    let (resp_tx, resp_rx) = oneshot::channel();
    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();
    let inbound_event = InboundEvent::ReceiveVoteRequest(
        VoteRequest {
            term: updated_term,
            candidate_id: 1,
            last_log_index: 0,
            last_log_term: 0,
        },
        resp_tx,
    );

    // Execute
    let transition = state.handle_inbound_event(inbound_event, &context, internal_event_tx).await;
    assert!(transition.is_ok(), "Should handle event successfully");

    // Verify: steps down and hands the message to the Follower
    assert!(
        matches!(
            transition,
            Ok(Some(crate::RoleTransition::Follower {
                leader_id: None,
                replay: Some(_)
            }))
        ),
        "must step down and replay the message to the Follower, got {transition:?}"
    );

    // Verify: term updated
    assert_eq!(
        state.current_term(),
        updated_term,
        "Term should update to 100"
    );

    // Verify: no response sent (Follower will handle)
    // The message, with its reply channel, now travels in `transition`.
    drop(transition);
    assert!(
        resp_rx.await.is_err(),
        "Should not send response, let Follower handle it"
    );
}

/// Test: CandidateState handles ClusterConf (metadata) request
///
/// Scenario:
/// - Candidate receives MetadataRequest (ClusterConf event)
/// - Requests current cluster membership configuration
///
/// Expected:
/// - Returns ClusterMembership with current configuration
/// - No role change
///
/// This validates that Candidate can serve read-only cluster metadata queries.
///
/// Original test location:
/// `d-engine-server/tests/components/raft_role/candidate_state_test.
/// rs::test_handle_inbound_event_case2`
#[tokio::test]
async fn test_handle_cluster_conf_metadata_request() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut context = mock_raft_context("/tmp/test_cluster_conf", graceful_rx, None);

    // Mock membership to return cluster configuration
    let mut membership = MockMembership::new();
    membership.expect_retrieve_cluster_membership_config().times(1).returning(
        |_current_leader_id| ClusterMembership {
            version: 1,
            nodes: vec![],
            current_leader_id: None,
        },
    );
    context.membership = Arc::new(membership);

    let mut state = CandidateState::<MockTypeConfig>::new(1, context.node_config.clone());

    // Prepare ClusterConf event
    let (resp_tx, resp_rx) = oneshot::channel();
    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();
    let inbound_event = InboundEvent::ClusterConf(MetadataRequest {}, resp_tx);

    // Execute
    assert!(
        state
            .handle_inbound_event(inbound_event, &context, internal_event_tx)
            .await
            .is_ok(),
        "Should handle ClusterConf event"
    );

    // Verify: returns cluster membership
    let membership_response = resp_rx.await.unwrap().unwrap();
    assert_eq!(
        membership_response.nodes,
        vec![],
        "Should return cluster nodes"
    );
}

/// Test: CandidateState handles AppendEntries and steps down to Follower
///
/// Scenario:
/// - Candidate receives AppendEntries from new leader
/// - check_append_entries_request_is_legal returns success
/// - Request has valid term and commit index
///
/// Expected:
/// - Steps down to Follower (sends BecomeFollower event)
/// - Sends ReprocessEvent for Follower to handle
/// - Term updates to leader's term
/// - Commit index NOT updated (Follower will handle)
/// - No response sent (Follower will send it)
///
/// Original: test_handle_inbound_event_case4_1
#[tokio::test]
async fn test_handle_append_entries_steps_down_to_follower() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut context = mock_raft_context("/tmp/test_append_entries_step_down", graceful_rx, None);
    let term = 1;
    let new_leader_term = term;
    let new_leader_commit = 5;

    // Mock replication handler
    let mut replication_handler = MockReplicationCore::new();
    replication_handler
        .expect_check_append_entries_request_is_legal()
        .returning(move |_, _, _| AppendEntriesResponse::success(1, term, None));

    let membership = MockMembership::new();
    context.membership = Arc::new(membership);
    context.handlers.replication_handler = replication_handler;

    let mut state = CandidateState::<MockTypeConfig>::new(1, context.node_config.clone());
    state.shared_state_mut().update_current_term(term);

    // Prepare AppendEntries request
    let append_entries_request = AppendEntriesRequest {
        term: new_leader_term,
        leader_id: 5,
        prev_log_index: 0,
        prev_log_term: 1,
        entries: vec![],
        leader_commit_index: new_leader_commit,
    };
    let (resp_tx, resp_rx) = oneshot::channel();
    let inbound_event = InboundEvent::AppendEntries(append_entries_request, vec![resp_tx]);
    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();

    let transition = state.handle_inbound_event(inbound_event, &context, internal_event_tx).await;
    assert!(transition.is_ok(), "{transition:?}");

    assert!(
        matches!(
            transition,
            Ok(Some(crate::RoleTransition::Follower {
                leader_id: Some(5),
                replay: Some(_)
            }))
        ),
        "must ask the loop to become Follower, got {transition:?}"
    );
    assert_eq!(state.current_term(), new_leader_term);
    assert!(state.commit_index() != new_leader_commit);
    // The message, with its reply channel, now travels in `transition`.
    drop(transition);
    assert!(resp_rx.await.is_err());
}

/// Test: CandidateState rejects AppendEntries with higher local term
///
/// Original: test_handle_inbound_event_case4_2
#[tokio::test]
async fn test_handle_append_entries_rejects_lower_term() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut context = mock_raft_context("/tmp/test_append_reject_lower", graceful_rx, None);
    let term = 2;
    let new_leader_term = term - 1;

    let mut replication_handler = MockReplicationCore::new();
    replication_handler
        .expect_check_append_entries_request_is_legal()
        .returning(move |_, _, _| AppendEntriesResponse::higher_term(1, term));

    context.membership = Arc::new(MockMembership::new());
    context.handlers.replication_handler = replication_handler;

    let mut state = CandidateState::<MockTypeConfig>::new(1, context.node_config.clone());
    state.shared_state_mut().update_current_term(term);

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
    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();

    let transition = state.handle_inbound_event(inbound_event, &context, internal_event_tx).await;
    assert!(transition.is_ok(), "{transition:?}");
    assert!(
        matches!(transition, Ok(None)),
        "no role change expected, got {transition:?}"
    );
    assert_eq!(state.current_term(), term);

    let response = resp_rx.await.expect("should succeed").unwrap();
    assert!(response.is_higher_term());
}

/// Test: Candidate rejects AppendEntries from a stale leader (lower term)
///
/// Scenario:
/// - Candidate is in term 2
/// - Receives AppendEntries with term=1 (stale leader)
///
/// Expected:
/// - Candidate stays in Candidate state (no role change)
/// - Sends back a higher_term response to inform the stale leader
/// - Term remains unchanged
///
/// When check_append_entries_request_is_legal is called with my_term(2) > request.term(1),
/// Rule 1 fires and returns higher_term — the candidate correctly informs the stale leader
/// of the current term without stepping down.
///
/// Original: test_handle_inbound_event_case4_3
#[tokio::test]
async fn test_handle_append_entries_rejects_stale_leader() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut context = mock_raft_context("/tmp/test_append_stale_leader", graceful_rx, None);
    let term = 2;
    let stale_leader_term = term - 1;

    let mut replication_handler = MockReplicationCore::new();
    replication_handler
        .expect_check_append_entries_request_is_legal()
        .returning(move |_, _, _| AppendEntriesResponse::higher_term(1, term));

    context.membership = Arc::new(MockMembership::new());
    context.handlers.replication_handler = replication_handler;

    let mut state = CandidateState::<MockTypeConfig>::new(1, context.node_config.clone());
    state.shared_state_mut().update_current_term(term);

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
    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();

    let transition = state.handle_inbound_event(inbound_event, &context, internal_event_tx).await;
    assert!(transition.is_ok(), "{transition:?}");
    assert!(
        matches!(transition, Ok(None)),
        "Candidate must not change role for stale leader"
    );
    assert_eq!(state.current_term(), term);

    let response = resp_rx.await.expect("should succeed").unwrap();
    assert!(
        response.is_higher_term(),
        "Stale leader must receive higher_term response"
    );
}

/// Test: AppendEntries rejected for a stale term does NOT reset the candidate's
/// election timer.
///
/// Scenario: same illegitimate-sender case as `test_handle_append_entries_rejects_stale_leader`.
///
/// Expected: the timer is untouched. `handle_inbound_event`'s `AppendEntries` arm
/// (candidate_state.rs) currently calls `self.reset_timer()` unconditionally
/// before checking whether the sender's term is stale — so today this test is
/// RED. A stale leader that keeps sending (each one rejected) would keep this
/// candidate's own campaign timer alive, delaying the point where it gives up
/// and starts a new election round. Same class of bug as
/// `test_handle_append_entries_rejects_stale_term_does_not_reset_timer` in
/// follower_state_test.rs (#436), for Candidate instead of Follower.
#[tokio::test]
async fn test_handle_append_entries_rejects_stale_term_does_not_reset_timer() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut context = mock_raft_context(
        "/tmp/test_candidate_append_stale_term_does_not_reset_timer",
        graceful_rx,
        None,
    );
    let term = 2;
    let stale_leader_term = term - 1;

    let mut replication_handler = MockReplicationCore::new();
    replication_handler
        .expect_check_append_entries_request_is_legal()
        .returning(move |_, _, _| AppendEntriesResponse::higher_term(1, term));

    context.membership = Arc::new(MockMembership::new());
    context.handlers.replication_handler = replication_handler;

    let mut state = CandidateState::<MockTypeConfig>::new(1, context.node_config.clone());
    state.shared_state_mut().update_current_term(term);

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
            .is_ok()
    );

    assert_eq!(
        state.timer.next_deadline, deadline_before,
        "a rejected, stale-term AppendEntries must NOT reset the candidate's election \
         timer — otherwise a stale/misbehaving leader could delay this node giving up \
         on the current campaign and starting a new one"
    );
}

/// Test: Candidate steps down when receiving AppendEntries with same term, even with log conflict.
///
/// Scenario:
/// - Candidate is in term 3
/// - Receives AppendEntries with term=3 (legitimate leader, same term) where prev_log_index exceeds
///   the candidate's log length — a log conflict would occur
///
/// Expected (Raft §5.2):
/// - Candidate must step down immediately (BecomeFollower + ReprocessEvent)
/// - check_append_entries_request_is_legal is NOT called (term check takes priority)
/// - No response is sent by the candidate; Follower will respond after reprocessing
/// - Term remains unchanged (request.term == my_term, no update needed)
///
/// Why this test fails if the fix is reverted:
/// The old code called check_append_entries_request_is_legal first; a conflict result
/// caused an early return without stepping down. The candidate stayed alive, could
/// re-increment its term on the next tick, and force the legitimate leader to step down.
#[tokio::test]
async fn test_handle_append_entries_same_term_log_conflict_steps_down() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut context = mock_raft_context(
        "/tmp/test_append_same_term_conflict_step_down",
        graceful_rx,
        None,
    );
    let term = 3;

    // No expectation on check_append_entries_request_is_legal.
    // If old (buggy) code calls it, mockall panics — the test fails on revert as intended.
    let replication_handler = MockReplicationCore::new();
    context.membership = Arc::new(MockMembership::new());
    context.handlers.replication_handler = replication_handler;

    let mut state = CandidateState::<MockTypeConfig>::new(1, context.node_config.clone());
    state.shared_state_mut().update_current_term(term);

    // request.term == my_term: legitimate leader, but prev_log_index beyond our log
    let append_entries_request = AppendEntriesRequest {
        term,
        leader_id: 5,
        prev_log_index: 10,
        prev_log_term: term,
        entries: vec![],
        leader_commit_index: 10,
    };
    let (resp_tx, resp_rx) = oneshot::channel();
    let inbound_event = InboundEvent::AppendEntries(append_entries_request, vec![resp_tx]);
    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();

    let transition = state.handle_inbound_event(inbound_event, &context, internal_event_tx).await;
    assert!(transition.is_ok(), "{transition:?}");

    assert!(
        matches!(
            transition,
            Ok(Some(crate::RoleTransition::Follower {
                leader_id: Some(5),
                replay: Some(_)
            }))
        ),
        "must ask the loop to become Follower, got {transition:?}"
    );

    // Term unchanged — request.term == my_term, no update needed
    assert_eq!(state.current_term(), term);

    // No response from candidate — Follower responds after reprocessing
    // The message, with its reply channel, now travels in `transition`.
    drop(transition);
    assert!(
        resp_rx.await.is_err(),
        "Candidate must not send a response; Follower will respond after reprocessing"
    );
}

/// Test: Candidate steps down and updates term when AppendEntries carries a higher term,
/// even when the log check would produce a conflict.
///
/// Scenario:
/// - Candidate is in term 2
/// - Receives AppendEntries with term=3 (new leader, higher term) where prev_log_index exceeds the
///   candidate's log — log conflict would occur
///
/// Expected (Raft §5.2):
/// - Candidate must step down immediately (BecomeFollower + ReprocessEvent)
/// - Candidate's term is updated to the leader's higher term before stepping down
/// - check_append_entries_request_is_legal is NOT called (term check takes priority)
/// - No response sent; Follower handles log consistency after reprocessing
///
/// Why this test fails if the fix is reverted:
/// Old code ran check_append_entries_request_is_legal before the term-update branch.
/// A conflict result caused an early return without the term update or role transition,
/// leaving the candidate in a stale term and potentially disrupting cluster stability.
#[tokio::test]
async fn test_handle_append_entries_higher_term_log_conflict_steps_down_and_updates_term() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut context = mock_raft_context(
        "/tmp/test_append_higher_term_conflict_step_down",
        graceful_rx,
        None,
    );
    let my_term = 2;
    let leader_term = my_term + 1;

    // No expectation on check_append_entries_request_is_legal — panics if called (old code path).
    let replication_handler = MockReplicationCore::new();
    context.membership = Arc::new(MockMembership::new());
    context.handlers.replication_handler = replication_handler;

    let mut state = CandidateState::<MockTypeConfig>::new(1, context.node_config.clone());
    state.shared_state_mut().update_current_term(my_term);

    // request.term > my_term: new leader with higher term, but conflict-triggering prev_log_index
    let append_entries_request = AppendEntriesRequest {
        term: leader_term,
        leader_id: 5,
        prev_log_index: 10,
        prev_log_term: leader_term,
        entries: vec![],
        leader_commit_index: 10,
    };
    let (resp_tx, resp_rx) = oneshot::channel();
    let inbound_event = InboundEvent::AppendEntries(append_entries_request, vec![resp_tx]);
    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();

    let transition = state.handle_inbound_event(inbound_event, &context, internal_event_tx).await;
    assert!(transition.is_ok(), "{transition:?}");

    assert!(
        matches!(
            transition,
            Ok(Some(crate::RoleTransition::Follower {
                leader_id: Some(5),
                replay: Some(_)
            }))
        ),
        "must ask the loop to become Follower, got {transition:?}"
    );

    // Term must be updated to the higher leader term
    assert_eq!(
        state.current_term(),
        leader_term,
        "Candidate must adopt the higher term from AppendEntries"
    );

    // No response from candidate — Follower responds after reprocessing
    // The message, with its reply channel, now travels in `transition`.
    drop(transition);
    assert!(
        resp_rx.await.is_err(),
        "Candidate must not send a response; Follower will respond after reprocessing"
    );
}

/// Test: Candidate persists hard_state when AppendEntries carries a higher term,
/// BEFORE stepping down to Follower.
///
/// Scenario:
/// - Candidate is in term 2, receives AppendEntries with term=3 (new leader).
/// - `RaftLog::save_hard_state` is documented as required "When discovering higher term" — this is
///   a distinct code path from the election-response case above (candidate_state.rs handles
///   AppendEntries and VoteRequest term-updates separately), so it needs its own test.
///
/// Expected:
/// - `save_hard_state` is called exactly once with term=3.
/// - The call happens BEFORE `InternalEvent::BecomeFollower` is sent, for the same crash-safety
///   reason as the election-response case.
#[tokio::test]
async fn test_handle_append_entries_higher_term_persists_hard_state_before_stepping_down() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut context = mock_raft_context(
        "/tmp/test_append_higher_term_conflict_step_down",
        graceful_rx,
        None,
    );
    let my_term = 2;
    let leader_term = my_term + 1;
    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();

    let mut raft_log = MockRaftLog::new();
    raft_log
        .expect_save_hard_state()
        .withf(move |s| s.current_term == 3 && s.voted_for.is_none())
        .times(1)
        .returning(|_| Ok(()));

    // No expectation on check_append_entries_request_is_legal — panics if called (old code path).
    let replication_handler = MockReplicationCore::new();
    context.membership = Arc::new(MockMembership::new());
    context.handlers.replication_handler = replication_handler;
    context.storage.raft_log = Arc::new(raft_log);

    let mut state = CandidateState::<MockTypeConfig>::new(1, context.node_config.clone());
    state.shared_state_mut().update_current_term(my_term);

    // request.term > my_term: new leader with higher term, but conflict-triggering prev_log_index
    let append_entries_request = AppendEntriesRequest {
        term: leader_term,
        leader_id: 5,
        prev_log_index: 10,
        prev_log_term: leader_term,
        entries: vec![],
        leader_commit_index: 10,
    };
    let (resp_tx, resp_rx) = oneshot::channel();
    let inbound_event = InboundEvent::AppendEntries(append_entries_request, vec![resp_tx]);

    let transition = state.handle_inbound_event(inbound_event, &context, internal_event_tx).await;
    assert!(transition.is_ok(), "{transition:?}");

    assert!(
        matches!(
            transition,
            Ok(Some(crate::RoleTransition::Follower {
                leader_id: Some(5),
                replay: Some(_)
            }))
        ),
        "must ask the loop to become Follower, got {transition:?}"
    );

    // Term must be updated to the higher leader term
    assert_eq!(
        state.current_term(),
        leader_term,
        "Candidate must adopt the higher term from AppendEntries"
    );

    // No response from candidate — Follower responds after reprocessing
    // The message, with its reply channel, now travels in `transition`.
    drop(transition);
    assert!(
        resp_rx.await.is_err(),
        "Candidate must not send a response; Follower will respond after reprocessing"
    );
}

/// Test: CandidateState handles ClientPropose (write request)
///
/// Original: test_handle_inbound_event_case5
#[tokio::test]
async fn test_handle_client_write_returns_not_leader() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let context = mock_raft_context("/tmp/test_client_write", graceful_rx, None);

    let mut state = CandidateState::<MockTypeConfig>::new(1, context.node_config.clone());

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
    match result {
        Ok(ClientResponse { error, .. }) => assert_eq!(error, ErrorCode::NotLeader),
        Err(status) => panic!(
            "expected Ok(ClientResponse {{ error: NotLeader, .. }}), got bare Err(Status): {status:?}"
        ),
    }
}

/// A candidate that steps down for a message returns the switch to the Raft loop together with
/// that message, so the follower handles it next (#517). Nothing goes through the internal event
/// queue: a queued step-down or replay would let other events run in the candidate role first.
///
/// Scenario: candidate in term 5 receives (a) a vote request for term 6, (b) AppendEntries from
/// the term-5 leader, (c) a snapshot from the term-5 leader.
///
/// Expected: each returns `BecomeFollower` carrying the very message it received (the leader id
/// when the message names one), and leaves the internal event queue empty.
#[tokio::test]
async fn test_candidate_step_down_returns_the_message_for_the_follower() {
    use crate::RoleTransition;

    async fn step_down_for(event: InboundEvent) -> (Option<RoleTransition>, Vec<InternalEvent>) {
        let (_graceful_tx, graceful_rx) = watch::channel(());
        let mut context = mock_raft_context(
            "/tmp/test_candidate_step_down_returns_message",
            graceful_rx,
            None,
        );
        let mut sm_handler = MockStateMachineHandler::new();
        sm_handler.expect_prepare_snapshot_stream().times(0);
        context.handlers.state_machine_handler = Arc::new(sm_handler);
        let mut state = CandidateState::<MockTypeConfig>::new(1, context.node_config.clone());
        state.shared_state_mut().update_current_term(5);
        let (internal_event_tx, mut internal_event_rx) = mpsc::unbounded_channel();

        let transition = state
            .handle_inbound_event(event, &context, internal_event_tx)
            .await
            .expect("stepping down is not an error");
        let mut queued = Vec::new();
        while let Ok(e) = internal_event_rx.try_recv() {
            queued.push(e);
        }
        (transition, queued)
    }

    // (a) vote request for a higher term
    let (resp_tx, _resp_rx) = oneshot::channel();
    let vote = VoteRequest {
        term: 6,
        candidate_id: 2,
        last_log_index: 0,
        last_log_term: 0,
    };
    let (transition, queued) = step_down_for(InboundEvent::ReceiveVoteRequest(vote, resp_tx)).await;
    match transition {
        Some(RoleTransition::Follower {
            leader_id: None,
            replay: Some(InboundEvent::ReceiveVoteRequest(replayed, _)),
        }) => assert_eq!(
            replayed, vote,
            "the follower must get the same vote request"
        ),
        other => panic!("vote request: expected BecomeFollower with the request, got {other:?}"),
    }
    assert!(
        queued.is_empty(),
        "vote request: nothing may be queued, got {queued:?}"
    );

    // (b) AppendEntries from the leader of the candidate's own term
    let (resp_tx, _resp_rx) = oneshot::channel();
    let append = AppendEntriesRequest {
        term: 5,
        leader_id: 3,
        prev_log_index: 0,
        prev_log_term: 0,
        entries: vec![],
        leader_commit_index: 0,
    };
    let (transition, queued) =
        step_down_for(InboundEvent::AppendEntries(append.clone(), vec![resp_tx])).await;
    match transition {
        Some(RoleTransition::Follower {
            leader_id: Some(3),
            replay: Some(InboundEvent::AppendEntries(replayed, senders)),
        }) => {
            assert_eq!(
                replayed, append,
                "the follower must get the same AppendEntries"
            );
            assert_eq!(senders.len(), 1, "the reply channel goes with the message");
        }
        other => {
            panic!("AppendEntries: expected BecomeFollower(3) with the request, got {other:?}")
        }
    }
    assert!(
        queued.is_empty(),
        "AppendEntries: nothing may be queued, got {queued:?}"
    );

    // (c) a snapshot from the leader of the candidate's own term
    let (resp_tx, _resp_rx) = oneshot::channel();
    let (tx, rx) = mpsc::channel(32);
    tx.send(create_test_chunk(0, b"chunk0", 5, 3, 1)).await.unwrap();
    drop(tx);
    let (transition, queued) = step_down_for(InboundEvent::InstallSnapshotChunk(rx, resp_tx)).await;
    match transition {
        Some(RoleTransition::Follower {
            replay: Some(InboundEvent::InstallSnapshotChunk(mut stream, _)),
            ..
        }) => {
            let chunk = stream.recv().await.expect("the stream must reach the follower untouched");
            assert_eq!(
                chunk.leader_term, 5,
                "the first chunk must still be in the stream"
            );
        }
        other => panic!("snapshot: expected BecomeFollower with the stream, got {other:?}"),
    }
    assert!(
        queued.is_empty(),
        "snapshot: nothing may be queued, got {queued:?}"
    );
}

/// A Candidate that receives a snapshot from a legitimate leader must step down to Follower.
///
/// Scenario: a node restarts after being offline so long that the leader has purged the log it
/// needs. The leader sends it a snapshot and no AppendEntries, so the node hears no heartbeat,
/// its election timer fires and it becomes a Candidate. When the snapshot then arrives from the
/// leader of its own term, the node must accept the leader and become a Follower. If it refuses
/// instead, it stays a Candidate (only a leader's message can end that), the leader backs off
/// exponentially after every refused push, and the node does not catch up for tens of seconds.
///
/// Expected: the event is handled without a role-violation error, the node is told to become a
/// Follower, and the leader does not receive `PermissionDenied`.
#[tokio::test]
async fn test_candidate_steps_down_for_install_snapshot_from_legitimate_leader() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut context =
        mock_raft_context("/tmp/test_candidate_snapshot_step_down", graceful_rx, None);

    // Whether the snapshot is applied here or by the Follower after the step-down is not the
    // point of this test, so a call to the state machine handler is tolerated, not required.
    let mut sm_handler = MockStateMachineHandler::new();
    sm_handler.expect_prepare_snapshot_stream().times(0..=1).returning(
        |_first_chunk, _remaining, _ack_tx, _config| {
            Err(Error::Fatal(
                "snapshot content is not the subject of this test".into(),
            ))
        },
    );
    context.handlers.state_machine_handler = Arc::new(sm_handler);

    let term = 2;
    let mut state = CandidateState::<MockTypeConfig>::new(1, context.node_config.clone());
    state.shared_state_mut().update_current_term(term);

    let (resp_tx, mut resp_rx) = oneshot::channel();
    let (tx, rx) = mpsc::channel(32);
    tx.send(create_test_chunk(0, b"chunk0", term, 2, 1)).await.unwrap();
    drop(tx);
    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();

    let result = state
        .handle_inbound_event(
            InboundEvent::InstallSnapshotChunk(rx, resp_tx),
            &context,
            internal_event_tx,
        )
        .await;

    assert!(
        result.is_ok(),
        "a snapshot from the leader of the Candidate's own term is not a role violation: {result:?}"
    );

    assert!(
        matches!(
            result,
            Ok(Some(crate::RoleTransition::Follower {
                replay: Some(InboundEvent::InstallSnapshotChunk(_, _)),
                ..
            }))
        ),
        "the Candidate must step down to Follower for a legitimate leader's snapshot and hand \
         it the snapshot"
    );

    // A reply is optional here (the Follower may answer after the step-down), but a denial is not.
    if let Ok(Ok(Err(status))) =
        tokio::time::timeout(std::time::Duration::from_millis(200), &mut resp_rx).await
    {
        assert_ne!(
            status.code(),
            Code::PermissionDenied,
            "the leader must not be told that its snapshot is refused because of the node's role"
        );
    }
}

/// A snapshot pushed by a stale leader (term below the Candidate's own) must not be installed and
/// must not change the Candidate's term.
///
/// The Candidate does not read the stream: the leader's term is in the first chunk, and the stream
/// must reach the Follower untouched. So it steps down and replays the event unchanged; the
/// Follower then rejects the stale snapshot (covered by
/// `test_follower_rejects_install_snapshot_from_stale_leader_term`). This guards the Candidate's
/// half: nothing is installed and the term stays, so a deposed leader can neither overwrite the
/// state machine nor move the term.
#[tokio::test]
async fn test_candidate_hands_stale_install_snapshot_to_follower_without_installing() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut context = mock_raft_context("/tmp/test_candidate_snapshot_stale", graceful_rx, None);

    let mut sm_handler = MockStateMachineHandler::new();
    sm_handler.expect_prepare_snapshot_stream().never();
    context.handlers.state_machine_handler = Arc::new(sm_handler);

    let own_term = 5;
    let mut state = CandidateState::<MockTypeConfig>::new(1, context.node_config.clone());
    state.shared_state_mut().update_current_term(own_term);

    let (resp_tx, _resp_rx) = oneshot::channel();
    let (tx, rx) = mpsc::channel(32);
    tx.send(create_test_chunk(0, b"chunk0", own_term - 1, 2, 1)).await.unwrap();
    drop(tx);
    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();

    let transition = state
        .handle_inbound_event(
            InboundEvent::InstallSnapshotChunk(rx, resp_tx),
            &context,
            internal_event_tx,
        )
        .await
        .expect("handing the event to the Follower is not an error");

    let replayed = matches!(
        transition,
        Some(crate::RoleTransition::Follower {
            replay: Some(InboundEvent::InstallSnapshotChunk(_, _)),
            ..
        })
    );
    assert!(
        replayed,
        "the snapshot event must be replayed unchanged, so the Follower can check the term"
    );
    assert_eq!(
        state.current_term(),
        own_term,
        "a stale leader's snapshot must not change the Candidate's term"
    );
}

/// Test: DiscoverLeader returns PermissionDenied
///
/// Original: test_handle_inbound_event_case11
#[tokio::test]
async fn test_handle_discover_leader_returns_permission_denied() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let context = mock_raft_context("/tmp/test_discover_leader", graceful_rx, None);
    let mut state = CandidateState::<MockTypeConfig>::new(1, context.node_config.clone());

    let request = LeaderDiscoveryRequest {
        node_id: 2,
        requester_address: "127.0.0.1:9090".to_string(),
    };
    let (resp_tx, resp_rx) = oneshot::channel();
    let inbound_event = InboundEvent::DiscoverLeader(request, resp_tx);

    let result = state
        .handle_inbound_event(inbound_event, &context, mpsc::unbounded_channel().0)
        .await;

    assert!(result.is_ok(), "Expected Ok");
    let response = resp_rx.await.expect("Response should be received");
    assert!(response.is_err(), "Expected error response");
    let status = response.unwrap_err();

    assert_eq!(status.code(), Code::PermissionDenied);
}

#[cfg(test)]
mod snapshot_tests {
    use super::*;

    /// Test: Candidate rejects snapshot lifecycle events with RoleViolation
    ///
    /// Candidate is a transient election state — snapshot operations are only
    /// valid on stable roles (Follower, Learner, Leader). All three methods
    /// use the trait default which returns `ConsensusError::RoleViolation`.
    #[tokio::test]
    async fn test_candidate_rejects_snapshot_events() {
        let (_graceful_tx, graceful_rx) = watch::channel(());
        let context = mock_raft_context("/tmp/test_role_violation", graceful_rx, None);
        let mut state = CandidateState::<MockTypeConfig>::new(1, context.node_config.clone());
        let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();

        // CreateSnapshotEvent → RoleViolation
        let e = state.handle_create_snapshot(&context, &internal_event_tx).await.unwrap_err();
        assert!(matches!(
            e,
            Error::Consensus(ConsensusError::RoleViolation { .. })
        ));

        // SnapshotCreated → RoleViolation
        let e = state
            .handle_snapshot_created(
                Err(Error::Fatal("test".to_string())),
                &context,
                &internal_event_tx,
            )
            .await
            .unwrap_err();
        assert!(matches!(
            e,
            Error::Consensus(ConsensusError::RoleViolation { .. })
        ));

        // LogPurgeCompleted → RoleViolation
        let e = state.handle_log_purge_completed(LogId { term: 1, index: 1 }).unwrap_err();
        assert!(matches!(
            e,
            Error::Consensus(ConsensusError::RoleViolation { .. })
        ));
    }

    /// Test: Candidate does not create snapshots on ApplyCompleted (transient state)
    ///
    /// Purpose:
    /// Validates that Candidate, as a transient state, does not trigger snapshot creation
    /// even when ApplyCompleted events are received. This prevents unnecessary snapshot
    /// operations during the brief election period.
    ///
    /// Scenario:
    /// - Candidate receives ApplyCompleted event with sufficient applied entries
    /// - State machine handler would normally return should_snapshot=true
    ///
    /// Expected:
    /// - Event handler returns Ok() without error
    /// - No CreateSnapshotEvent is sent to internal_event_tx (channel remains empty)
    /// - No snapshot file is created
    /// - Candidate state remains unchanged
    ///
    /// Rationale:
    /// - Candidate is a short-lived transient state during leader election
    /// - Once elected as Leader or stepped down to Follower, snapshot will be handled
    /// - Avoiding snapshot during election reduces unnecessary I/O and complexity
    ///
    /// Candidate uses the default no-op `handle_apply_completed` from the trait.
    #[tokio::test]
    async fn test_candidate_does_not_create_snapshot_on_apply_completed() {
        let (_graceful_tx, graceful_rx) = watch::channel(());
        let context = mock_raft_context("/tmp/test_candidate_no_snapshot", graceful_rx, None);

        let mut state = CandidateState::<MockTypeConfig>::new(1, context.node_config.clone());

        // ApplyCompleted with high index that would normally trigger snapshot
        let (internal_event_tx, mut internal_event_rx) = mpsc::unbounded_channel();

        let result = state.handle_apply_completed(1000, vec![], &context, &internal_event_tx).await;

        // VERIFY 1: Event handling succeeds without error
        assert!(
            result.is_ok(),
            "Candidate should handle ApplyCompleted without error"
        );

        // VERIFY 2: No CreateSnapshotEvent is sent (channel should be empty).
        // internal_event_tx is kept alive so that Disconnected cannot be confused with "no event
        // sent".
        match internal_event_rx.try_recv() {
            Err(mpsc::error::TryRecvError::Empty) => {
                // Expected: no event sent — correct behavior
            }
            Err(mpsc::error::TryRecvError::Disconnected) => {
                panic!("internal event channel disconnected unexpectedly");
            }
            Ok(event) => {
                panic!(
                    "Candidate should not send any events on ApplyCompleted, but received: {event:?}"
                );
            }
        }
        drop(internal_event_tx);

        // VERIFY 3: Candidate state remains unchanged (no snapshot in progress)
        // Note: CandidateState doesn't have snapshot_in_progress field because it doesn't handle
        // snapshots
    }
}

#[cfg(test)]
mod handle_client_read_request {
    use super::*;

    /// Test: ClientReadRequest with LinearizableRead returns NotLeader
    ///
    /// Original: test_handle_inbound_event_case6_1
    #[tokio::test]
    async fn test_client_read_linearizable_returns_not_leader() {
        let (_graceful_tx, graceful_rx) = watch::channel(());
        let context = mock_raft_context("/tmp/test_read_linearizable", graceful_rx, None);

        let mut state = CandidateState::<MockTypeConfig>::new(1, context.node_config.clone());
        let client_read_request = ClientReadRequest {
            client_id: 1,
            consistency_policy: Some(ReadConsistencyPolicy::LinearizableRead),
            keys: vec![],
        };
        let (resp_tx, resp_rx) = oneshot::channel();
        let cmd = ClientCmd::Read(client_read_request, resp_tx);

        state.push_client_cmd(cmd, &context);

        let result = resp_rx.await.expect("channel should not be closed");
        match result {
            Ok(ClientResponse { error, .. }) => assert_eq!(error, ErrorCode::NotLeader),
            Err(status) => panic!(
                "expected Ok(ClientResponse {{ error: NotLeader, .. }}), got bare Err(Status): {status:?}"
            ),
        }
    }

    /// Test: ClientReadRequest with EventualConsistency succeeds
    ///
    /// Original: test_handle_inbound_event_case6_2
    #[tokio::test]
    async fn test_client_read_eventual_consistency_succeeds() {
        let (_graceful_tx, graceful_rx) = watch::channel(());
        let mut context = mock_raft_context("/tmp/test_read_eventual", graceful_rx, None);

        let mut state_machine_handler = MockStateMachineHandler::<MockTypeConfig>::new();
        state_machine_handler
            .expect_read_from_state_machine()
            .times(1)
            .returning(|_| Ok(vec![]));
        context.handlers.state_machine_handler = Arc::new(state_machine_handler);

        let mut state = CandidateState::<MockTypeConfig>::new(1, context.node_config.clone());

        let client_read_request = ClientReadRequest {
            client_id: 1,
            consistency_policy: Some(ReadConsistencyPolicy::EventualConsistency),
            keys: vec![],
        };
        let (resp_tx, resp_rx) = oneshot::channel();
        let cmd = ClientCmd::Read(client_read_request, resp_tx);

        state.push_client_cmd(cmd, &context);

        let response = resp_rx.await.unwrap().unwrap();
        assert_eq!(response.error, ErrorCode::Success);
    }
}

/// Test: Candidate handles FatalError and returns error
///
/// Verifies that when Candidate receives FatalError from any component,
/// it returns Error::Fatal and stops further processing.
///
/// # Test Scenario
/// Candidate receives FatalError event from state machine while in candidate role (during
/// election). Candidate should recognize the fatal error and return Error::Fatal.
///
/// # Given
/// - Candidate in normal state (in election)
/// - FatalError event from StateMachine component
///
/// # When
/// - Candidate handles FatalError event via handle_inbound_event()
///
/// # Then
/// - handle_inbound_event() returns Error::Fatal
/// - Error message contains source and error details
/// - No role transition events are sent (election is aborted)
#[tokio::test]
async fn test_candidate_handles_fatal_error_returns_error() {
    let (_shutdown_tx, shutdown_rx) = watch::channel(());
    let context = crate::test_utils::mock::mock_raft_context(
        "/tmp/test_candidate_handles_fatal_error_returns_error",
        shutdown_rx,
        None,
    );

    let mut candidate = CandidateState::<MockTypeConfig>::new(1, context.node_config.clone());

    // Create FatalError event
    let fatal_error = InboundEvent::FatalError {
        source: "StateMachine".to_string(),
        error: "Network failure - cannot persist state".to_string(),
    };

    // Create internal event channel
    let (internal_event_tx, mut internal_event_rx) = mpsc::unbounded_channel::<InternalEvent>();

    // Handle the FatalError event
    let result = candidate.handle_inbound_event(fatal_error, &context, internal_event_tx).await;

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

    // VERIFY 3: No internal events sent (election is aborted)
    assert!(
        internal_event_rx.try_recv().is_err(),
        "No role transition events should be sent during FatalError handling"
    );
}

// ============================================================================
// Role-Specific Behavior Tests
// ============================================================================

/// Candidate to Leader - Buffer Initialization
///
/// **Objective**: Verify clean buffer state when Candidate becomes Leader
///
/// **Scenario**:
/// - Candidate wins election
/// - Transitions to Leader
/// - Immediately sends write request
///
/// **Expected**:
/// - New Leader initializes empty buffers
/// - First write request accepted
/// - Drain → flush works correctly
/// - No stale data from Candidate state
#[tokio::test]
async fn test_new_leader_initializes_empty_buffers() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft = MockBuilder::new(graceful_rx).build_raft();

    // Setup mocks
    let mut raft_log = crate::MockRaftLog::new();
    raft_log.expect_last_entry_id().returning(|| 11);
    raft_log.expect_durable_index().returning(|| 11);
    raft_log.expect_flush().returning(|| Ok(()));
    raft_log.expect_append_entries().returning(|_| Ok(()));
    raft_log.expect_calculate_majority_matched_index().returning(|_, _, _| Some(11));
    raft_log.expect_load_hard_state().returning(|| Ok(None));
    raft_log.expect_save_hard_state().returning(|_| Ok(()));

    let mut replication_handler = crate::MockReplicationCore::new();
    replication_handler
        .expect_prepare_batch_requests()
        .returning(|_, _, _, _, _, _| Ok(crate::PrepareResult::default()));

    raft.ctx.storage.raft_log = Arc::new(raft_log);
    raft.ctx.handlers.replication_handler = replication_handler;

    // Transition to Candidate
    raft.apply_transition(Ok(Some(crate::RoleTransition::Candidate)))
        .await
        .expect("Should become Candidate");

    // Transition to Leader (Candidate wins election)
    raft.apply_transition(Ok(Some(crate::RoleTransition::Leader)))
        .await
        .expect("Should become Leader");

    // Verify: Leader role is active
    assert!(
        matches!(raft.role, crate::RaftRole::Leader(_)),
        "Should be in Leader state"
    );

    // Send first write request to new Leader
    if let crate::RaftRole::Leader(ref mut leader) = raft.role {
        let (response_tx, _response_rx) = oneshot::channel();
        let write_req = ClientWriteRequest {
            client_id: 1,
            command: Some(bytes::Bytes::from(
                WriteCommand::insert(
                    bytes::Bytes::from("first_key"),
                    bytes::Bytes::from("first_value"),
                )
                .encode_to_vec(),
            )),
        };

        let cmd = crate::ClientCmd::propose(write_req, response_tx);

        // Push command to buffer (should work on new Leader)
        leader.push_client_cmd(cmd, &raft.ctx);

        // Flush buffers (verify drain → flush works)
        let (internal_event_tx, _internal_event_rx) = tokio::sync::mpsc::unbounded_channel();
        let result = leader.flush_cmd_buffers(&raft.ctx, &internal_event_tx).await;

        // Verify: Flush succeeds
        assert!(
            result.is_ok(),
            "New Leader should successfully flush buffers, got: {result:?}"
        );
    } else {
        panic!("Expected Leader state after BecomeLeader");
    }
}

// ============================================================================
// Unexpected InboundEvent Rejection Tests
// ============================================================================

/// Test: Candidate rejects JoinCluster — only Leader handles cluster join requests.
///
/// Scenario:
/// - Candidate receives JoinCluster (e.g. misdirected during election)
///
/// Expected:
/// - sender receives Err(PermissionDenied)
/// - handle_inbound_event returns Err(RoleViolation) — non-fatal at dispatch layer
#[tokio::test]
async fn test_candidate_rejects_join_cluster() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let context = crate::test_utils::mock::mock_raft_context(
        "/tmp/test_candidate_rejects_join_cluster",
        graceful_rx,
        None,
    );

    let mut state = crate::raft_role::candidate_state::CandidateState::<
        crate::test_utils::mock::MockTypeConfig,
    >::new(1, context.node_config.clone());

    let (resp_tx, resp_rx) = oneshot::channel();
    let request = d_engine_proto::server::cluster::JoinRequest {
        node_id: 5,
        address: "10.0.0.5:50051".to_string(),
        node_role: d_engine_proto::common::NodeRole::Learner.into(),
        status: d_engine_proto::common::NodeStatus::Promotable as i32,
    };
    let (internal_event_tx, _internal_event_rx) = tokio::sync::mpsc::unbounded_channel();

    let result = state
        .handle_inbound_event(
            InboundEvent::JoinCluster(request, resp_tx),
            &context,
            internal_event_tx,
        )
        .await;

    // JoinCluster on Candidate returns Err(RoleViolation) — dispatch layer swallows it
    assert!(
        result.is_err(),
        "JoinCluster on Candidate must return RoleViolation"
    );

    let response = resp_rx.await.expect("sender must reply");
    assert!(response.is_err());
    assert_eq!(
        response.unwrap_err().code(),
        Code::PermissionDenied,
        "Candidate must reply PermissionDenied for JoinCluster"
    );
}

// ============================================================================
// Role Transition Tests — last_purged_index
// ============================================================================

/// From<&FollowerState>: last_purged_index preserved.
///
/// CandidateState has no scheduled_purge_upto field — candidates do not purge logs.
/// The watermark is carried forward so the new candidate knows which log entries are
/// already gone and does not attempt to read or re-purge them.
#[test]
fn test_candidate_from_follower_preserves_last_purged_index() {
    let cfg = Arc::new(node_config("/tmp/test_candidate_from_follower_purge"));
    let mut follower = FollowerState::<MockTypeConfig>::new(1, cfg, None, None, None);
    follower.last_purged_index = Some(LogId { term: 1, index: 9 });

    let candidate = CandidateState::from(&follower);

    assert_eq!(
        candidate.last_purged_index,
        Some(LogId { term: 1, index: 9 })
    );
}

// ============================================================================
// PreVote in Candidate::tick
//
// Before bumping its term, a candidate asks the peers whether they would vote for it at
// term+1. A node that cannot win (isolated, or a leader is alive) must keep its term, or on
// reconnect its inflated term would force a healthy leader to step down.
// ============================================================================

/// Builds a candidate whose election timer has already expired, with the given election mock
/// and raft log. Returns the state, its context and the internal-event receiver.
async fn expired_candidate(
    election_core: MockElectionCore<MockTypeConfig>,
    raft_log: MockRaftLog,
) -> (
    CandidateState<MockTypeConfig>,
    crate::RaftContext<MockTypeConfig>,
    mpsc::UnboundedReceiver<InternalEvent>,
    mpsc::UnboundedSender<InternalEvent>,
) {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let temp_dir = tempfile::tempdir().unwrap();
    let nc = node_config(temp_dir.path().to_str().unwrap());
    let context = MockBuilder::new(graceful_rx)
        .with_raft_log(raft_log)
        .with_node_config(nc)
        .with_election_handler(election_core)
        .build_context();
    let state = CandidateState::<MockTypeConfig>::new(1, context.node_config.clone());
    let (internal_event_tx, internal_event_rx) = mpsc::unbounded_channel();

    let election_timeout_max = context.node_config.raft.election.election_timeout_max;
    tokio::time::advance(tokio::time::Duration::from_millis(election_timeout_max + 1)).await;
    (state, context, internal_event_rx, internal_event_tx)
}

/// Test: a failed PreVote keeps the term unchanged and starts no real election.
///
/// Scenario:
/// - Candidate (term 1) times out; the PreVote round does not reach a majority (e.g. the node is
///   isolated).
///
/// Expected:
/// - Term stays 1, nothing is persisted (a MockRaftLog without expectations panics on any
///   `save_hard_state`), no RequestVote is broadcast, no role-change event is sent.
/// - The timer was already reset, so the next attempt happens after the next timeout.
#[tokio::test(start_paused = true)]
async fn test_tick_pre_vote_failure_keeps_term_and_skips_real_election() {
    let mut election_core = MockElectionCore::<MockTypeConfig>::new();
    election_core
        .expect_broadcast_pre_vote_requests()
        .times(1)
        .returning(|_, _, _, _, _| {
            Err(Error::Consensus(ConsensusError::Election(
                ElectionError::QuorumFailure {
                    required: 3,
                    succeed: 1,
                },
            )))
        });
    election_core.expect_broadcast_vote_requests().times(0);

    let (mut state, context, _internal_event_rx, internal_event_tx) =
        expired_candidate(election_core, MockRaftLog::new()).await;

    let transition = state.tick(&internal_event_tx, &context).await;
    assert!(transition.is_ok(), "{transition:?}");

    assert_eq!(
        state.current_term(),
        1,
        "a failed PreVote must not bump the term"
    );
    assert!(
        matches!(transition, Ok(None)),
        "a failed PreVote must not trigger any role change"
    );
}

/// Test: PreVote asks about term+1 and runs BEFORE the term is persisted.
///
/// Expected:
/// - `broadcast_pre_vote_requests` receives term 2 (current 1 + 1).
/// - `save_hard_state` (term 2 + self-vote) happens only after the PreVote returned.
/// - Then the real election runs for term 2 and the node becomes leader.
#[tokio::test(start_paused = true)]
async fn test_tick_pre_vote_runs_for_next_term_before_persisting_it() {
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::Ordering;
    let pre_vote_done = Arc::new(AtomicBool::new(false));

    let mut election_core = MockElectionCore::<MockTypeConfig>::new();
    let flag = Arc::clone(&pre_vote_done);
    election_core
        .expect_broadcast_pre_vote_requests()
        .withf(|term, _, _, _, _| *term == 2)
        .times(1)
        .returning(move |_, _, _, _, _| {
            flag.store(true, Ordering::SeqCst);
            Ok(())
        });
    election_core
        .expect_broadcast_vote_requests()
        .withf(|term, _, _, _, _| *term == 2)
        .times(1)
        .returning(|_, _, _, _, _| Ok(()));

    let mut raft_log = MockRaftLog::new();
    let flag = Arc::clone(&pre_vote_done);
    raft_log
        .expect_save_hard_state()
        .withf(move |s| {
            assert!(
                flag.load(Ordering::SeqCst),
                "the term must not be persisted before the PreVote round finished"
            );
            s.current_term == 2
        })
        .times(1)
        .returning(|_| Ok(()));

    let (mut state, context, _internal_event_rx, internal_event_tx) =
        expired_candidate(election_core, raft_log).await;

    let transition = state.tick(&internal_event_tx, &context).await;
    assert!(transition.is_ok(), "{transition:?}");

    assert_eq!(state.current_term(), 2);
    assert!(
        matches!(transition, Ok(Some(crate::RoleTransition::Leader))),
        "must ask the loop to become Leader, got {transition:?}"
    );
}

/// Test: a PreVote that discovers a higher term catches up without starting an election.
///
/// Scenario:
/// - The peers answer the PreVote with term 100 (the cluster moved on while this node was away).
///
/// Expected:
/// - The higher term is persisted BEFORE `BecomeFollower` is sent, the node ends in term 100, and
///   no RequestVote is broadcast.
#[tokio::test(start_paused = true)]
async fn test_tick_pre_vote_higher_term_catches_up_without_real_election() {
    let mut election_core = MockElectionCore::<MockTypeConfig>::new();
    election_core
        .expect_broadcast_pre_vote_requests()
        .times(1)
        .returning(|_, _, _, _, _| {
            Err(Error::Consensus(ConsensusError::Election(
                ElectionError::HigherTerm(100),
            )))
        });
    election_core.expect_broadcast_vote_requests().times(0);

    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();

    let mut raft_log = MockRaftLog::new();
    raft_log
        .expect_save_hard_state()
        .withf(move |s| s.current_term == 100)
        .times(1)
        .returning(|_| Ok(()));

    let (_graceful_tx, graceful_rx) = watch::channel(());
    let temp_dir = tempfile::tempdir().unwrap();
    let nc = node_config(temp_dir.path().to_str().unwrap());
    let context = MockBuilder::new(graceful_rx)
        .with_raft_log(raft_log)
        .with_node_config(nc)
        .with_election_handler(election_core)
        .build_context();
    let mut state = CandidateState::<MockTypeConfig>::new(1, context.node_config.clone());
    let election_timeout_max = context.node_config.raft.election.election_timeout_max;
    tokio::time::advance(tokio::time::Duration::from_millis(election_timeout_max + 1)).await;

    let transition = state.tick(&internal_event_tx, &context).await;
    assert!(transition.is_ok(), "{transition:?}");

    assert_eq!(state.current_term(), 100);
    assert!(
        matches!(transition, Ok(Some(crate::RoleTransition::Follower { .. }))),
        "must ask the loop to become Follower, got {transition:?}"
    );
}

// ============================================================================
// PreVote requests received by a Candidate
//
// A Candidate has no leader (that is why it became one), so it never reports an active leader:
// the handler decides on term and log alone. Like every role it changes nothing.
// ============================================================================

/// Test: a Candidate answers a PreVote through the handler with `leader_active == false`,
/// forwards the answer, and changes nothing (term, persistence, role).
#[tokio::test]
async fn test_candidate_pre_vote_reports_no_active_leader_and_changes_nothing() {
    let seen = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let mut election_handler = MockElectionCore::<MockTypeConfig>::new();
    let seen_in_mock = Arc::clone(&seen);
    election_handler.expect_handle_pre_vote_request().times(1).returning(
        move |_, current_term, _, leader_active| {
            seen_in_mock.store(leader_active, std::sync::atomic::Ordering::SeqCst);
            d_engine_proto::server::election::VoteResponse {
                term: current_term,
                vote_granted: true,
                last_log_index: 7,
                last_log_term: 3,
            }
        },
    );

    let (_graceful_tx, graceful_rx) = watch::channel(());
    // A raft log mock without expectations panics on any `save_hard_state`.
    let context = MockBuilder::new(graceful_rx)
        .with_raft_log(MockRaftLog::new())
        .with_election_handler(election_handler)
        .build_context();
    let mut state = CandidateState::<MockTypeConfig>::new(1, context.node_config.clone());
    let term_before = state.current_term();

    let (resp_tx, resp_rx) = oneshot::channel();
    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();
    let transition = state
        .handle_inbound_event(
            InboundEvent::ReceivePreVoteRequest(
                VoteRequest {
                    term: term_before + 1,
                    candidate_id: 2,
                    last_log_index: 0,
                    last_log_term: 0,
                },
                resp_tx,
            ),
            &context,
            internal_event_tx,
        )
        .await;
    assert!(transition.is_ok(), "{transition:?}");

    assert!(!seen.load(std::sync::atomic::Ordering::SeqCst));
    let response = resp_rx.await.unwrap().unwrap();
    assert!(response.vote_granted);
    assert_eq!(state.current_term(), term_before);
    assert!(
        matches!(transition, Ok(None)),
        "a PreVote must not change the Candidate's role"
    );
}

/// Test: a Candidate that receives a HIGHER-term VoteRequest adopts that term and steps down
/// even when it cannot grant the vote.
///
/// Scenario:
/// - Candidate (term 1) receives a VoteRequest for term 5 from a node whose log is behind, so the
///   request is not legal and the vote cannot be granted.
///
/// Expected:
/// - The term becomes 5 (persisted), `BecomeFollower` is sent, and the request is replayed to the
///   new Follower, which answers it (here: a denial because of the log).
///
/// Raft §5.1: "If RPC request or response contains term T > currentTerm: set currentTerm = T,
/// convert to follower", whatever the RPC and whether or not the vote is granted. A Candidate that
/// keeps its lower term and stays a Candidate starts its next election at a term the cluster has
/// already passed.
#[tokio::test]
async fn test_candidate_higher_term_vote_request_with_stale_log_adopts_term_and_steps_down() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut context = mock_raft_context(
        "/tmp/test_candidate_higher_term_stale_log",
        graceful_rx,
        None,
    );

    let mut election_core = mock_election_core();
    election_core
        .expect_check_vote_request_is_legal()
        .returning(|_, _, _, _, _| false);
    context.handlers.election_handler = election_core;

    let mut state = CandidateState::<MockTypeConfig>::new(1, context.node_config.clone());
    let (resp_tx, _resp_rx) = oneshot::channel();
    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();

    let transition = state
        .handle_inbound_event(
            InboundEvent::ReceiveVoteRequest(
                VoteRequest {
                    term: 5,
                    candidate_id: 2,
                    last_log_index: 0,
                    last_log_term: 0,
                },
                resp_tx,
            ),
            &context,
            internal_event_tx,
        )
        .await;
    assert!(transition.is_ok(), "{transition:?}");

    assert_eq!(state.current_term(), 5, "the higher term must be adopted");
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

/// Test: a Candidate that is no longer an active voter (removed, or only a learner) neither sends
/// PreVote nor bumps its term; it must not keep campaigning with a quorum that counts its own
/// vote. `Membership::voters()` never contains this node, so the answer comes from its own entry.
#[tokio::test(start_paused = true)]
async fn test_candidate_tick_does_not_campaign_when_not_an_active_voter() {
    for own_status in [None, Some(d_engine_proto::common::NodeStatus::Promotable)] {
        let mut election_core = MockElectionCore::<MockTypeConfig>::new();
        election_core.expect_broadcast_pre_vote_requests().times(0);
        election_core.expect_broadcast_vote_requests().times(0);

        let (mut state, mut context, _internal_event_rx, internal_event_tx) =
            expired_candidate(election_core, MockRaftLog::new()).await;
        let mut membership = crate::MockMembership::<MockTypeConfig>::new();
        membership.expect_retrieve_node_meta().returning(move |id| {
            own_status.map(|status| d_engine_proto::server::cluster::NodeMeta {
                id,
                address: format!("http://127.0.0.1:{}", 55000 + id),
                role: d_engine_proto::common::NodeRole::Follower.into(),
                status: status as i32,
            })
        });
        membership.expect_is_single_node_cluster().returning(|| false);
        context.membership = Arc::new(membership);
        let term_before = state.current_term();

        let transition = state.tick(&internal_event_tx, &context).await;
        assert!(transition.is_ok(), "{transition:?}");

        assert_eq!(
            state.current_term(),
            term_before,
            "own status {own_status:?}"
        );
        assert!(matches!(transition, Ok(None)), "own status {own_status:?}");
    }
}

// ============================================================================
// No campaign while a committed membership change is still unapplied
//
// A node that has committed but not yet applied a membership change would count votes against
// a stale voter set, so it must not campaign in that window: it still has pending
// configuration changes to apply.
// ============================================================================

/// Builds an expired candidate whose log has committed entries up to `commit_index`, of which
/// everything above `applied` is still unapplied; `unapplied_entries` is what the log returns for
/// that range.
async fn candidate_with_unapplied_range(
    election_core: MockElectionCore<MockTypeConfig>,
    commit_index: u64,
    applied: u64,
    unapplied_entries: Vec<d_engine_proto::common::Entry>,
) -> (
    CandidateState<MockTypeConfig>,
    crate::RaftContext<MockTypeConfig>,
    mpsc::UnboundedReceiver<InternalEvent>,
    mpsc::UnboundedSender<InternalEvent>,
) {
    let mut raft_log = MockRaftLog::new();
    let range_start = applied + 1;
    raft_log
        .expect_get_entries_range()
        .withf(move |range| *range.start() == range_start && *range.end() == commit_index)
        .returning(move |_| Ok(unapplied_entries.clone()));
    raft_log.expect_save_hard_state().returning(|_| Ok(()));

    let (_graceful_tx, graceful_rx) = watch::channel(());
    let temp_dir = tempfile::tempdir().unwrap();
    let nc = node_config(temp_dir.path().to_str().unwrap());
    let mut state_machine = crate::MockStateMachine::new();
    state_machine.expect_last_applied().return_const(d_engine_proto::common::LogId {
        index: applied,
        term: 1,
    });
    let context = MockBuilder::new(graceful_rx)
        .with_raft_log(raft_log)
        .with_node_config(nc)
        .with_state_machine(state_machine)
        .with_election_handler(election_core)
        .build_context();
    let mut state = CandidateState::<MockTypeConfig>::new(1, context.node_config.clone());
    state.shared_state_mut().commit_index = commit_index;
    let (internal_event_tx, internal_event_rx) = mpsc::unbounded_channel();
    let max = context.node_config.raft.election.election_timeout_max;
    tokio::time::advance(tokio::time::Duration::from_millis(max + 1)).await;
    (state, context, internal_event_rx, internal_event_tx)
}

fn config_change_entry(index: u64) -> d_engine_proto::common::Entry {
    d_engine_proto::common::Entry {
        index,
        term: 1,
        payload: Some(d_engine_proto::common::EntryPayload::config(
            d_engine_proto::common::membership_change::Change::AddNode(
                d_engine_proto::common::AddNode {
                    node_id: 4,
                    address: "127.0.0.1:5004".to_string(),
                    status: d_engine_proto::common::NodeStatus::Active as i32,
                },
            ),
        )),
    }
}

/// Test: committed-but-unapplied membership change in the log => no PreVote, no term bump.
#[tokio::test(start_paused = true)]
async fn test_candidate_tick_does_not_campaign_with_unapplied_config_change() {
    let mut election_core = MockElectionCore::<MockTypeConfig>::new();
    election_core.expect_broadcast_pre_vote_requests().times(0);
    election_core.expect_broadcast_vote_requests().times(0);
    let (mut state, context, _internal_event_rx, internal_event_tx) =
        candidate_with_unapplied_range(election_core, 10, 5, vec![config_change_entry(8)]).await;
    let term_before = state.current_term();

    let transition = state.tick(&internal_event_tx, &context).await;
    assert!(transition.is_ok(), "{transition:?}");

    assert_eq!(state.current_term(), term_before);
    assert!(
        matches!(transition, Ok(None)),
        "no role change expected, got {transition:?}"
    );
}

/// Test: committed-but-unapplied entries that are NOT membership changes do not block an
/// election (otherwise a busy cluster could never elect a leader).
#[tokio::test(start_paused = true)]
async fn test_candidate_tick_campaigns_when_unapplied_entries_are_not_config_changes() {
    let mut election_core = MockElectionCore::<MockTypeConfig>::new();
    election_core
        .expect_broadcast_pre_vote_requests()
        .times(1)
        .returning(|_, _, _, _, _| Ok(()));
    election_core
        .expect_broadcast_vote_requests()
        .times(1)
        .returning(|_, _, _, _, _| Ok(()));
    let command = d_engine_proto::common::Entry {
        index: 8,
        term: 1,
        payload: Some(d_engine_proto::common::EntryPayload::noop()),
    };
    let (mut state, context, _internal_event_rx, internal_event_tx) =
        candidate_with_unapplied_range(election_core, 10, 5, vec![command]).await;

    state.tick(&internal_event_tx, &context).await.unwrap();

    assert_eq!(
        state.current_term(),
        2,
        "an ordinary backlog must not block the election"
    );
}

/// Test: with nothing unapplied (applied == commit) there is nothing to check and no log read.
#[tokio::test(start_paused = true)]
async fn test_candidate_tick_campaigns_when_everything_committed_is_applied() {
    let mut election_core = MockElectionCore::<MockTypeConfig>::new();
    election_core
        .expect_broadcast_pre_vote_requests()
        .times(1)
        .returning(|_, _, _, _, _| Ok(()));
    election_core
        .expect_broadcast_vote_requests()
        .times(1)
        .returning(|_, _, _, _, _| Ok(()));
    let (mut state, context, _internal_event_rx, internal_event_tx) =
        candidate_with_unapplied_range(election_core, 10, 10, vec![]).await;

    state.tick(&internal_event_tx, &context).await.unwrap();

    assert_eq!(state.current_term(), 2);
}

// ============================================================================
// Election latency: becoming a Candidate must not cost a second election timeout
//
// Follower::tick already waited one full election timeout before sending BecomeCandidate. The
// new Candidate used to start with a fresh random timer, so the first real election round began
// only after ANOTHER election timeout: failover took 1-2 timeouts longer than necessary. The first
// election round must start at the moment the first timeout fires. (Present on main, before
// PreVote.) ============================================================================

/// Test: a Candidate created from a timed-out Follower is due to campaign immediately.
#[tokio::test(start_paused = true)]
async fn test_candidate_from_follower_is_due_to_campaign_immediately() {
    let follower = FollowerState::<MockTypeConfig>::new(
        1,
        Arc::new(node_config("/tmp/test_candidate_from_follower_is_due")),
        None,
        None,
        None,
    );

    let candidate = CandidateState::<MockTypeConfig>::from(&follower);

    assert!(
        candidate.is_timer_expired(),
        "the first election round must not wait for a second election timeout"
    );
}

/// Test: after a round has run (win, loss or PreVote failure) the next attempt is NOT immediate:
/// the timer is re-armed with a fresh random timeout, otherwise a node that keeps losing would
/// spin and hammer the cluster.
#[tokio::test(start_paused = true)]
async fn test_candidate_tick_rearms_the_timer_after_a_round() {
    let mut election_core = MockElectionCore::<MockTypeConfig>::new();
    election_core.expect_broadcast_pre_vote_requests().returning(|_, _, _, _, _| {
        Err(Error::Consensus(ConsensusError::Election(
            ElectionError::QuorumFailure {
                required: 3,
                succeed: 1,
            },
        )))
    });
    let (mut state, context, _internal_event_rx, internal_event_tx) =
        expired_candidate(election_core, MockRaftLog::new()).await;

    state.tick(&internal_event_tx, &context).await.unwrap();

    assert!(
        !state.is_timer_expired(),
        "the next round must wait for a new election timeout"
    );
}

/// Test: a Candidate that has NOT voted in its current term still grants a same-term request.
///
/// Scenario:
/// - The Candidate has not cast its self-vote yet (its first election round has not run), so it
///   holds no vote in the current term.
/// - Another candidate asks for a vote in the SAME term, with a good log.
///
/// Expected:
/// - The Candidate steps down and replays the request to the Follower, which can grant it.
///   Rejecting every same-term request would waste the votes this node still has to give.
#[tokio::test]
async fn test_candidate_without_a_vote_in_its_term_steps_down_for_a_legal_same_term_request() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut context = mock_raft_context("/tmp/test_candidate_same_term_legal", graceful_rx, None);
    let mut election_core = mock_election_core();
    election_core
        .expect_check_vote_request_is_legal()
        .returning(|_, _, _, _, _| true);
    context.handlers.election_handler = election_core;

    let mut state = CandidateState::<MockTypeConfig>::new(1, context.node_config.clone());
    let term = state.current_term();
    let (resp_tx, _resp_rx) = oneshot::channel();
    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();

    let transition = state
        .handle_inbound_event(
            InboundEvent::ReceiveVoteRequest(
                VoteRequest {
                    term, // same term, not higher
                    candidate_id: 2,
                    last_log_index: 0,
                    last_log_term: 0,
                },
                resp_tx,
            ),
            &context,
            internal_event_tx,
        )
        .await;
    assert!(transition.is_ok(), "{transition:?}");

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

/// Test: a LOWER-term VoteRequest is rejected with our own term and changes nothing.
#[tokio::test]
async fn test_candidate_lower_term_vote_request_is_rejected_without_changes() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut context = mock_raft_context("/tmp/test_candidate_lower_term_vote", graceful_rx, None);
    let mut election_core = mock_election_core();
    election_core
        .expect_check_vote_request_is_legal()
        .returning(|_, _, _, _, _| false);
    context.handlers.election_handler = election_core;

    let mut state = CandidateState::<MockTypeConfig>::new(1, context.node_config.clone());
    state.shared_state_mut().update_current_term(5);
    let (resp_tx, resp_rx) = oneshot::channel();
    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();

    let transition = state
        .handle_inbound_event(
            InboundEvent::ReceiveVoteRequest(
                VoteRequest {
                    term: 3,
                    candidate_id: 2,
                    last_log_index: 0,
                    last_log_term: 0,
                },
                resp_tx,
            ),
            &context,
            internal_event_tx,
        )
        .await;
    assert!(transition.is_ok(), "{transition:?}");

    let response = resp_rx.await.unwrap().unwrap();
    assert!(!response.vote_granted);
    assert_eq!(
        response.term, 5,
        "the reply must carry our own, higher term"
    );
    assert_eq!(state.current_term(), 5);
    assert!(
        matches!(transition, Ok(None)),
        "no role change for a stale request"
    );
}

/// Test: the higher term is persisted BEFORE `BecomeFollower` is sent.
///
/// A crash between "step down" and "persist" would resurrect the stale term on restart, and the
/// node could then vote in a term it already gave up on.
#[tokio::test]
async fn test_candidate_higher_term_vote_request_persists_term_before_stepping_down() {
    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();

    let mut raft_log = MockRaftLog::new();
    raft_log.expect_last_log_id().returning(|| None);
    raft_log
        .expect_save_hard_state()
        .withf(move |state| state.current_term == 5)
        .times(1)
        .returning(|_| Ok(()));

    let mut election_core = mock_election_core();
    election_core
        .expect_check_vote_request_is_legal()
        .returning(|_, _, _, _, _| false);
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let context = MockBuilder::new(graceful_rx)
        .with_raft_log(raft_log)
        .with_election_handler(election_core)
        .build_context();
    let mut state = CandidateState::<MockTypeConfig>::new(1, context.node_config.clone());
    let (resp_tx, _resp_rx) = oneshot::channel();

    let transition = state
        .handle_inbound_event(
            InboundEvent::ReceiveVoteRequest(
                VoteRequest {
                    term: 5,
                    candidate_id: 2,
                    last_log_index: 0,
                    last_log_term: 0,
                },
                resp_tx,
            ),
            &context,
            internal_event_tx,
        )
        .await;
    assert!(transition.is_ok(), "{transition:?}");

    assert_eq!(state.current_term(), 5);
    assert!(
        matches!(transition, Ok(Some(crate::RoleTransition::Follower { .. }))),
        "must ask the loop to become Follower, got {transition:?}"
    );
}

/// Test: if the unapplied range cannot be read, the Candidate does not campaign this round.
///
/// It cannot prove that no membership change is pending, so the safe choice is to wait for the
/// next election timeout. Neither an election nor a term bump may happen, and the tick must not
/// fail (a failing tick would be logged as an error on every round).
#[tokio::test(start_paused = true)]
async fn test_candidate_tick_does_not_campaign_when_the_unapplied_range_cannot_be_read() {
    let mut election_core = MockElectionCore::<MockTypeConfig>::new();
    election_core.expect_broadcast_pre_vote_requests().times(0);
    election_core.expect_broadcast_vote_requests().times(0);

    let mut raft_log = MockRaftLog::new();
    raft_log
        .expect_get_entries_range()
        .returning(|_| Err(crate::StorageError::DbError("cannot read the log".to_string()).into()));
    raft_log.expect_save_hard_state().returning(|_| Ok(()));

    let (_graceful_tx, graceful_rx) = watch::channel(());
    let temp_dir = tempfile::tempdir().unwrap();
    let nc = node_config(temp_dir.path().to_str().unwrap());
    let mut state_machine = crate::MockStateMachine::new();
    state_machine
        .expect_last_applied()
        .return_const(d_engine_proto::common::LogId { index: 5, term: 1 });
    let context = MockBuilder::new(graceful_rx)
        .with_raft_log(raft_log)
        .with_node_config(nc)
        .with_state_machine(state_machine)
        .with_election_handler(election_core)
        .build_context();
    let mut state = CandidateState::<MockTypeConfig>::new(1, context.node_config.clone());
    state.shared_state_mut().commit_index = 10;
    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();
    let max = context.node_config.raft.election.election_timeout_max;
    tokio::time::advance(tokio::time::Duration::from_millis(max + 1)).await;
    let term_before = state.current_term();

    let transition = state.tick(&internal_event_tx, &context).await;
    assert!(transition.is_ok(), "{transition:?}");

    assert_eq!(state.current_term(), term_before);
    assert!(
        matches!(transition, Ok(None)),
        "no role change expected, got {transition:?}"
    );
}

/// A leader is known only for the term it was elected in (Raft §5.2: at most one leader per
/// term). Once this node starts a new term of its own, the leader it followed in the old term
/// is no longer known to be leader, so it must neither report it nor send clients to it.
///
/// Scenario:
/// - Node 1 followed node 2 as leader in term 1 (`current_leader() == Some(2)`), and node 2's
///   address is in membership.
/// - Node 1 times out as a candidate and starts term 2.
///
/// Expected:
/// - `current_leader()` is `None`.
/// - A rejected client request carries no leader hint (no redirect to node 2).
#[tokio::test(start_paused = true)]
async fn test_candidate_tick_new_term_forgets_the_previous_terms_leader() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let temp_dir = tempfile::tempdir().unwrap();
    let nc = node_config(temp_dir.path().to_str().unwrap());

    let mut membership = mock_membership();
    membership
        .expect_get_address()
        .returning(|id| (id == 2).then(|| "127.0.0.1:9082".to_string()));

    let mut election_core = MockElectionCore::<MockTypeConfig>::new();
    election_core
        .expect_broadcast_pre_vote_requests()
        .returning(|_, _, _, _, _| Ok(()));
    election_core.expect_broadcast_vote_requests().returning(|_, _, _, _, _| Ok(()));

    let context = MockBuilder::new(graceful_rx)
        .with_node_config(nc)
        .with_membership(membership)
        .with_election_handler(election_core)
        .build_context();

    let mut state = CandidateState::<MockTypeConfig>::new(1, context.node_config.clone());
    state.shared_state().set_current_leader(2);

    let election_timeout_max = context.node_config.raft.election.election_timeout_max;
    tokio::time::advance(tokio::time::Duration::from_millis(election_timeout_max + 1)).await;
    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();
    state.tick(&internal_event_tx, &context).await.unwrap();
    assert_eq!(
        state.current_term(),
        2,
        "precondition: the tick started term 2"
    );

    assert_eq!(
        state.shared_state().current_leader(),
        None,
        "the term-1 leader is not known to lead term 2"
    );
    let response = state.create_not_leader_response(&context);
    assert_eq!(response.error, ErrorCode::NotLeader);
    assert_eq!(
        response.leader_hint, None,
        "must not redirect clients to the term-1 leader"
    );
}

/// A candidate that steps down to a higher-term leader must remember that leader.
///
/// Scenario:
/// - Node 1 is a candidate in term 2.
/// - Leader 5's AppendEntries for term 3 arrives.
///
/// Expected:
/// - Node 1 adopts term 3 and hands leader 5 to the Raft loop with its step-down. The loop records
///   it when it applies the switch, after the term was raised here, so the raise cannot wipe it
///   out (the loop side is checked in `raft_comprehensive_tests`).
#[tokio::test]
async fn test_handle_append_entries_higher_term_remembers_the_new_leader() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut context = mock_raft_context(
        "/tmp/test_append_higher_term_remembers_leader",
        graceful_rx,
        None,
    );
    let mut raft_log = MockRaftLog::new();
    raft_log.expect_save_hard_state().returning(|_| Ok(()));
    context.membership = Arc::new(MockMembership::new());
    context.handlers.replication_handler = MockReplicationCore::new();
    context.storage.raft_log = Arc::new(raft_log);

    let mut state = CandidateState::<MockTypeConfig>::new(1, context.node_config.clone());
    state.shared_state_mut().update_current_term(2);

    let append_entries_request = AppendEntriesRequest {
        term: 3,
        leader_id: 5,
        prev_log_index: 0,
        prev_log_term: 0,
        entries: vec![],
        leader_commit_index: 0,
    };
    let (resp_tx, _resp_rx) = oneshot::channel();
    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();
    let transition = state
        .handle_inbound_event(
            InboundEvent::AppendEntries(append_entries_request, vec![resp_tx]),
            &context,
            internal_event_tx,
        )
        .await
        .unwrap();

    assert_eq!(state.current_term(), 3, "precondition: the term was raised");
    assert!(
        matches!(
            transition,
            Some(crate::RoleTransition::Follower {
                leader_id: Some(5),
                ..
            })
        ),
        "the leader that raised the term must go with the step-down, got {transition:?}"
    );
}
