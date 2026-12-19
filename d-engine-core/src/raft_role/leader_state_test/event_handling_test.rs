//! Tests for leader state event handling
//!
//! This module tests the `handle_inbound_event` method for various inbound events
//! including vote requests, append entries, client operations, and more.

use std::sync::Arc;

use bytes::Bytes;
use d_engine_proto::client::WriteCommand;
use d_engine_proto::server::cluster::ClusterMembership;
use d_engine_proto::server::cluster::MetadataRequest;
use d_engine_proto::server::election::VoteRequest;
use d_engine_proto::server::election::VoteResponse;
use d_engine_proto::server::replication::AppendEntriesRequest;
use d_engine_proto::server::replication::AppendEntriesResponse;
use prost::Message;
use tokio::sync::mpsc;
use tokio::sync::watch;
use tonic::Code;
use tonic::Status;
use tracing_test::traced_test;

use crate::ClientCmd;
use crate::Error;
use crate::MockRaftLog;
use crate::MockReplicationCore;
use crate::MockStateMachineHandler;
use crate::client::ClientReadRequest;
use crate::client::ClientWriteRequest;
use crate::config::RaftNodeConfig;
use crate::config::ReadConsistencyPolicy;
use crate::event::InboundEvent;
use crate::raft_role::leader_state::LeaderState;
use crate::role_state::RaftRoleState;
use crate::test_utils::create_test_chunk;
use crate::test_utils::mock::MockBuilder;
use crate::test_utils::mock::MockTypeConfig;
use crate::test_utils::mock::mock_raft_context;
use crate::utils::convert::safe_kv_bytes;
use tokio::sync::oneshot;

// ============================================================================
// Test Helper Functions
// ============================================================================

/// Create a mock membership for testing (default: multi-node cluster)
fn create_mock_membership() -> crate::MockMembership<MockTypeConfig> {
    let mut membership = crate::MockMembership::new();
    membership.expect_is_single_node_cluster().returning(|| false);
    membership
}

/// Helper to create VoteRequest event
fn setup_handle_inbound_event_case1_params(
    resp_tx: oneshot::Sender<std::result::Result<VoteResponse, Status>>,
    term: u64,
) -> InboundEvent {
    InboundEvent::ReceiveVoteRequest(
        VoteRequest {
            term,
            candidate_id: 1,
            last_log_index: 0,
            last_log_term: 0,
        },
        resp_tx,
    )
}

// ============================================================================
// Vote Request Event Tests
// ============================================================================

/// Test handling VoteRequest when leader's term >= request term
///
/// # Test Scenario
/// Leader receives VoteRequest with term equal to or less than its own term.
/// The leader should reject the vote and remain as leader.
///
/// # Given
/// - Leader with current_term = T
/// - VoteRequest with term = T (same term)
///
/// # When
/// - Leader handles VoteRequest event
///
/// # Then
/// - VoteResponse returned with vote_granted = false
/// - No role transition event sent
/// - Leader's term remains unchanged
#[tokio::test]
#[traced_test]
async fn test_handle_vote_request_reject_same_term() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let context = mock_raft_context(
        "/tmp/test_handle_vote_request_reject_same_term",
        graceful_rx,
        None,
    );

    let mut state = LeaderState::<MockTypeConfig>::new(1, context.node_config.clone());
    let term_before = state.current_term();
    let request_term = term_before;

    // Prepare function params
    let (resp_tx, resp_rx) = oneshot::channel();
    let (internal_event_tx, mut internal_event_rx) = mpsc::unbounded_channel();
    let inbound_event = setup_handle_inbound_event_case1_params(resp_tx, request_term);

    assert!(
        state
            .handle_inbound_event(inbound_event, &context, internal_event_tx)
            .await
            .is_ok()
    );

    // Receive response with vote_granted = false
    assert!(!resp_rx.await.unwrap().unwrap().vote_granted);

    // No internal event receives
    assert!(internal_event_rx.try_recv().is_err());

    // Term should not be updated
    assert_eq!(term_before, state.current_term());
}

/// Test handling VoteRequest when request term > leader's term
///
/// # Test Scenario
/// Leader receives VoteRequest with higher term, triggering step-down to follower.
///
/// # Given
/// - Leader with current_term = T
/// - VoteRequest with term = T + 1 (higher term)
///
/// # When
/// - Leader handles VoteRequest event
///
/// # Then
/// - Leader steps down to Follower (BecomeFollower event sent)
/// - Event is reprocessed (ReprocessEvent sent)
/// - Leader's term is updated to the higher term
/// - No response sent on original channel (will be handled after step-down)
#[tokio::test]
#[traced_test]
async fn test_handle_vote_request_step_down_on_higher_term() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let context = mock_raft_context(
        "/tmp/test_handle_vote_request_step_down_on_higher_term",
        graceful_rx,
        None,
    );

    let updated_term = 100;

    let mut state = LeaderState::<MockTypeConfig>::new(1, context.node_config.clone());

    // Prepare function params
    let (resp_tx, resp_rx) = oneshot::channel();
    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();
    let inbound_event = setup_handle_inbound_event_case1_params(resp_tx, updated_term);

    let r = state.handle_inbound_event(inbound_event, &context, internal_event_tx).await;
    let transition = &r;
    assert!(r.is_ok());

    // Step to Follower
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

    // Term should be updated
    assert_eq!(state.current_term(), updated_term);

    // Make sure this assert is at the end of the test function.
    // Because we should wait handle_inbound_event fun finish running after the role
    // events been consumed above.
    // The request, with its reply channel, now travels in the returned transition.
    drop(r);
    assert!(resp_rx.await.is_err());
}

// ============================================================================
// Cluster Configuration Event Tests
// ============================================================================

/// Test handling ClusterConf (metadata) request
///
/// # Test Scenario
/// Leader receives request for cluster membership configuration.
///
/// # Given
/// - Leader with configured membership
/// - Mock membership returns cluster config
///
/// # When
/// - Leader handles ClusterConf event
///
/// # Then
/// - ClusterMembership response is sent successfully
/// - Membership data matches mock configuration
#[tokio::test]
#[traced_test]
async fn test_handle_cluster_conf_metadata_request() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut context = mock_raft_context(
        "/tmp/test_handle_cluster_conf_metadata_request",
        graceful_rx,
        None,
    );
    let mut membership = create_mock_membership();
    membership.expect_can_rejoin().returning(|_, _| Ok(()));
    membership.expect_retrieve_cluster_membership_config().times(1).returning(
        |_current_leader_id| ClusterMembership {
            version: 1,
            nodes: vec![],
            current_leader_id: None,
        },
    );
    context.membership = Arc::new(membership);

    let mut state = LeaderState::<MockTypeConfig>::new(1, context.node_config.clone());

    // Prepare function params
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

/// A leader that removes itself from the cluster revokes the read lease when it decides to
/// step down, not when the Raft loop later processes `BecomeFollower`.
#[tokio::test]
async fn test_step_down_self_removed_revokes_lease_before_become_follower() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let raft_context = mock_raft_context("/tmp/test_self_removed_revokes_lease", graceful_rx, None);

    let node_config = raft_context.node_config();
    let mut leader_state = LeaderState::<MockTypeConfig>::new(1, node_config);
    let lease = Arc::clone(&leader_state.shared_state.read_lease);
    leader_state.test_update_lease_timestamp();
    assert!(
        lease.is_valid(crate::now_ms()),
        "precondition: lease must be valid"
    );

    let transition = leader_state.handle_self_removed();
    assert!(transition.is_ok(), "{transition:?}");

    assert!(
        matches!(
            transition,
            Ok(Some(crate::RoleTransition::Follower {
                leader_id: None,
                ..
            }))
        ),
        "must ask the loop to become Follower, got {transition:?}"
    );
    assert!(
        !lease.is_valid(crate::now_ms()),
        "lease must be revoked at the detection point, before the Raft loop handles BecomeFollower"
    );
}

// ============================================================================
// AppendEntries Event Tests
// ============================================================================

/// Test rejecting AppendEntries when leader's term >= request term
///
/// # Test Scenario
/// Leader receives AppendEntries from another node with same or lower term.
/// This should be rejected as invalid (two leaders in same term).
///
/// # Given
/// - Leader with current_term = T
/// - AppendEntries request with term = T
///
/// # When
/// - Leader handles AppendEntries event
///
/// # Then
/// - Response with success = false and is_higher_term = true
/// - Leader remains in leader role
#[tokio::test]
#[traced_test]
async fn test_handle_append_entries_reject_same_term() {
    // Prepare Leader State
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let context = mock_raft_context(
        "/tmp/test_handle_append_entries_reject_same_term",
        graceful_rx,
        None,
    );
    let mut state = LeaderState::<MockTypeConfig>::new(1, context.node_config.clone());

    // Update my term higher than request one
    let my_term = 10;
    let request_term = my_term;
    state.shared_state_mut().update_current_term(my_term);

    // Prepare request
    let append_entries_request = AppendEntriesRequest {
        term: request_term,
        leader_id: 1,
        prev_log_index: 0,
        prev_log_term: 1,
        entries: vec![],
        leader_commit_index: 0,
    };
    let (resp_tx, resp_rx) = oneshot::channel();
    let inbound_event = InboundEvent::AppendEntries(append_entries_request, vec![resp_tx]);

    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();

    // Execute fun
    state
        .handle_inbound_event(inbound_event, &context, internal_event_tx)
        .await
        .expect("should succeed");

    // Validate request should receive AppendEntriesResponse with success = false
    let response = resp_rx.await.unwrap().unwrap();
    assert!(response.is_higher_term());
}

/// Test stepping down on AppendEntries with higher term
///
/// # Test Scenario
/// Leader receives AppendEntries from another node with higher term.
/// This indicates a new leader has been elected, so step down to follower.
///
/// # Given
/// - Leader with current_term = T
/// - AppendEntries request with term = T + 1 from new leader
///
/// # When
/// - Leader handles AppendEntries event
///
/// # Then
/// - Leader steps down to Follower (BecomeFollower event sent)
/// - Event is reprocessed to handle as follower
/// - Leader's term is updated to request term
/// - No response sent on original channel
#[tokio::test]
#[traced_test]
async fn test_handle_append_entries_step_down_on_higher_term() {
    // Prepare Leader State

    // Prepare leader term smaller than request one
    let my_term = 10;
    let request_term = my_term + 1;

    // Initializing Shutdown Signal
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let context = MockBuilder::new(graceful_rx)
        .with_db_path("/tmp/test_handle_append_entries_step_down_on_higher_term")
        .build_context();
    let mut state = LeaderState::<MockTypeConfig>::new(1, context.node_config.clone());

    // Update my term higher than request one
    state.shared_state_mut().update_current_term(my_term);

    // Prepare request
    let new_leader_id = 7;
    let append_entries_request = AppendEntriesRequest {
        term: request_term,
        leader_id: new_leader_id,
        prev_log_index: 0,
        prev_log_term: 1,
        entries: vec![],
        leader_commit_index: 0,
    };
    let (resp_tx, resp_rx) = oneshot::channel();
    let inbound_event = InboundEvent::AppendEntries(append_entries_request, vec![resp_tx]);

    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();

    // Test fun
    let transition = state.handle_inbound_event(inbound_event, &context, internal_event_tx).await;
    assert!(transition.is_ok(), "{transition:?}");

    // Validate criterias: step down as Follower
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

    // Validate no response received
    // The request, with its reply channel, now travels in the returned transition.
    drop(transition);
    assert!(resp_rx.await.is_err());
}

/// Leader A (term 10) hears AppendEntries from node 7 in term 11 and steps down.
///
/// The loop names node 7 as leader as soon as the call returns. If term 11 were saved
/// only later, when the follower replays the request, A would for a while report
/// "leader is 7" while its own term is still 10, and a crash in between would leave
/// term 10 on disk. So term 11 must be on disk before the call returns, as on every
/// other step-down on a higher term.
#[tokio::test]
async fn test_handle_append_entries_higher_term_saves_term_before_stepping_down() {
    let my_term = 10;
    let request_term = my_term + 1;
    let new_leader_id = 7;

    let mut raft_log = MockRaftLog::new();
    raft_log
        .expect_save_hard_state()
        .withf(move |s| s.current_term == request_term && s.voted_for.is_none())
        .times(1)
        .returning(|_| Ok(()));

    let (_graceful_tx, graceful_rx) = watch::channel(());
    let context = MockBuilder::new(graceful_rx)
        .with_db_path("/tmp/test_handle_append_entries_higher_term_saves_term_before_stepping_down")
        .with_raft_log(raft_log)
        .build_context();
    let mut state = LeaderState::<MockTypeConfig>::new(1, context.node_config.clone());
    state.shared_state_mut().update_current_term(my_term);

    let append_entries_request = AppendEntriesRequest {
        term: request_term,
        leader_id: new_leader_id,
        prev_log_index: 0,
        prev_log_term: 1,
        entries: vec![],
        leader_commit_index: 0,
    };
    let (resp_tx, _resp_rx) = oneshot::channel();
    let inbound_event = InboundEvent::AppendEntries(append_entries_request, vec![resp_tx]);
    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();

    let transition = state.handle_inbound_event(inbound_event, &context, internal_event_tx).await;

    assert!(
        matches!(
            transition,
            Ok(Some(crate::RoleTransition::Follower {
                leader_id: Some(7),
                replay: Some(_),
            }))
        ),
        "must ask the loop to follow node 7, got {transition:?}"
    );
    assert_eq!(
        state.current_term(),
        request_term,
        "term 11 must be adopted before the loop names node 7 as leader"
    );
}

// ============================================================================
// Client Request Event Tests
// ============================================================================

/// Test handling ClientPropose (write) request successfully
///
/// # Test Scenario
/// Leader receives client write request and processes it successfully.
///
/// # Given
/// - Leader state ready to process requests
/// - Mock replication handler returns successful quorum
///
/// # When
/// - Leader handles ClientPropose event
///
/// # Then
/// - Request is processed successfully (Ok result)
/// - Replication handler is called once
#[tokio::test]
#[traced_test]
async fn test_handle_client_propose_success() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut context =
        mock_raft_context("/tmp/test_handle_client_propose_success", graceful_rx, None);
    // Setup replication handler to return success
    context
        .handlers
        .replication_handler
        .expect_prepare_batch_requests()
        .times(1)
        .returning(|_, _, _, _, _, _| Ok(crate::PrepareResult::default()));
    let mut raft_log = MockRaftLog::new();
    raft_log.expect_last_entry_id().returning(|| 4);
    context.storage.raft_log = Arc::new(raft_log);

    // New state
    let mut state = LeaderState::<MockTypeConfig>::new(1, context.node_config.clone());
    // Client writes are admitted only while a quorum has answered recently.
    state.last_heartbeat_send_ts = crate::now_ms();
    state.test_renew_lease_from_send_ts(
        context.node_config.raft.read_consistency.lease_duration_ms,
        0,
    );

    // Handle inbound event
    let (resp_tx, _resp_rx) = oneshot::channel();
    let cmd = ClientCmd::propose(
        ClientWriteRequest {
            client_id: 1,
            command: Some(Bytes::from(
                WriteCommand::delete(Bytes::new()).encode_to_vec(),
            )),
        },
        resp_tx,
    );

    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();

    // Push to buffer then flush to trigger replication
    state.push_client_cmd(cmd, &context);
    state
        .flush_cmd_buffers(&context, &internal_event_tx)
        .await
        .expect("flush should succeed");
}

/// Test handling ClientReadRequest with linearizable read failure
///
/// # Test Scenario
/// Leader receives linearizable read request but replication fails.
///
/// # Given
/// - Leader with read batching threshold = 1 (immediate flush)
/// - Mock replication handler returns Fatal error
///
/// # When
/// - Leader handles ClientReadRequest with LinearizableRead policy
///
/// # Then
/// - Event handling succeeds (error sent to client via channel)
/// - Client receives error response with FailedPrecondition code
#[tokio::test]
#[traced_test]
async fn test_handle_client_read_linearizable_failure() {
    // Prepare Leader State
    let mut replication_handler = MockReplicationCore::new();
    replication_handler
        .expect_prepare_batch_requests()
        .times(1)
        .returning(|_, _, _, _, _, _| Err(Error::Fatal("".to_string())));

    // Initializing Shutdown Signal
    let (_graceful_tx, graceful_rx) = watch::channel(());

    let mut node_config = RaftNodeConfig::default();
    node_config.raft.batching.max_batch_size = 1; // Immediately flush

    let context = MockBuilder::new(graceful_rx)
        .with_db_path("/tmp/test_handle_client_read_linearizable_failure")
        .with_replication_handler(replication_handler)
        .with_node_config(node_config)
        .build_context();

    let mut state = LeaderState::<MockTypeConfig>::new(1, context.node_config.clone());

    // Prepare request
    let keys = vec![safe_kv_bytes(1)];

    let client_read_request = ClientReadRequest {
        client_id: 1,
        keys,
        consistency_policy: Some(ReadConsistencyPolicy::LinearizableRead),
    };
    let (resp_tx, resp_rx) = oneshot::channel();
    let cmd = ClientCmd::Read(client_read_request, resp_tx);

    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();

    // Push to buffer
    state.push_client_cmd(cmd, &context);

    // Flush: triggers quorum verification which will fail
    state.flush_cmd_buffers(&context, &internal_event_tx).await.ok();

    // Client receives error via response channel
    let e = resp_rx.await.unwrap().unwrap_err();
    assert_eq!(e.code(), Code::FailedPrecondition);
}

/// Test handling ClientReadRequest with linearizable read success
///
/// # Test Scenario
/// Leader receives linearizable read request and successfully confirms with quorum.
///
/// # Given
/// - Leader with commit_index = 1
/// - Mock replication handler returns successful quorum with new commit index = 3
/// - Mock state machine handler ready to serve reads
///
/// # When
/// - Leader handles ClientReadRequest with LinearizableRead policy
///
/// # Then
/// - Leader's commit_index is updated to 3
/// - Client receives successful read response
#[tokio::test]
#[traced_test]
async fn test_handle_client_read_linearizable_success() {
    let expect_new_commit_index = 3;
    // Prepare Leader State
    let mut replication_handler = MockReplicationCore::new();
    replication_handler
        .expect_prepare_batch_requests()
        .times(1)
        .returning(|_, _, _, _, _, _| Ok(crate::PrepareResult::default()));

    // Mock state machine handler: read_from_state_machine called when ApplyCompleted fires.
    let mut state_machine_handler = MockStateMachineHandler::new();
    state_machine_handler.expect_should_snapshot().returning(|_| false);
    state_machine_handler.expect_read_from_state_machine().returning(|_| Ok(vec![]));

    // Initializing Shutdown Signal
    let (_graceful_tx, graceful_rx) = watch::channel(());

    let mut node_config = RaftNodeConfig::default();
    node_config.raft.batching.max_batch_size = 1; // Immediately flush

    // MemFirst: handle_log_flushed(expect_new_commit_index) commits to last_entry_id(),
    // so last_entry_id() must be >= durable=expect_new_commit_index.
    let mut raft_log = MockRaftLog::new();
    raft_log.expect_last_entry_id().returning(move || expect_new_commit_index);
    raft_log.expect_durable_index().returning(|| 0);
    raft_log.expect_last_log_id().returning(|| None);
    raft_log.expect_flush().returning(|| Ok(()));
    raft_log.expect_load_hard_state().returning(|| Ok(None));
    raft_log.expect_save_hard_state().returning(|_| Ok(()));
    raft_log.expect_calculate_majority_matched_index().returning(|_, _, _| None);
    raft_log.expect_close().returning(|| ());

    let context = MockBuilder::new(graceful_rx)
        .with_db_path("/tmp/test_handle_client_read_linearizable_success")
        .with_replication_handler(replication_handler)
        .with_state_machine_handler(state_machine_handler)
        .with_node_config(node_config)
        .with_raft_log(raft_log)
        .build_context();

    let mut state = LeaderState::<MockTypeConfig>::new(1, context.node_config.clone());
    // noop committed — leader is ready to serve linearizable reads.
    state.noop_log_id = Some(1);
    // Pre-set commit_index = 1 so read_index=max(1,1)=1 > last_applied=0 → read deferred to
    // pending_reads.
    state.update_commit_index(1).expect("should succeed");

    // Prepare request
    let keys = vec![safe_kv_bytes(1)];
    let client_read_request = ClientReadRequest {
        client_id: 1,
        consistency_policy: Some(ReadConsistencyPolicy::LinearizableRead),
        keys,
    };
    let (resp_tx, resp_rx) = oneshot::channel();
    let cmd = ClientCmd::Read(client_read_request, resp_tx);

    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();

    // Push to buffer
    state.push_client_cmd(cmd, &context);

    // Flush: prepare_batch_requests fires-and-forgets; read deferred to pending_reads[1]
    state
        .flush_cmd_buffers(&context, &internal_event_tx)
        .await
        .expect("should succeed");

    // Advance commit to 3 via single-voter flush path
    state.cluster_metadata.single_voter = true;
    state
        .handle_log_flushed(expect_new_commit_index, &context, &internal_event_tx)
        .await;

    // Validation criteria 1: Leader commit should be updated to: 3
    assert_eq!(state.shared_state().commit_index, expect_new_commit_index);

    // Simulate SM apply: ApplyCompleted fires pending_reads for read_index <= 3
    state
        .handle_apply_completed(
            expect_new_commit_index,
            vec![],
            &context,
            &internal_event_tx,
        )
        .await
        .expect("ApplyCompleted should succeed");

    // Validation criteria 2: resp_rx receives Ok() (released by ApplyCompleted)
    assert!(resp_rx.await.unwrap().is_ok());
}

/// Test handling ClientReadRequest encountering higher term during replication
///
/// # Test Scenario
/// Leader receives linearizable read request but discovers higher term during replication.
/// This triggers step-down to follower.
///
/// # Given
/// - Leader with commit_index = 1
/// - Mock replication handler returns HigherTerm error
///
/// # When
/// - Leader handles ClientReadRequest with LinearizableRead policy
///
/// # Then
/// - Leader's commit_index remains at 1 (operation aborted)
/// - BecomeFollower event is sent
/// - Client receives error response
#[tokio::test]
#[traced_test]
async fn test_handle_client_read_encounters_higher_term() {
    // Prepare Leader State
    let mut replication_handler = MockReplicationCore::new();
    replication_handler
        .expect_prepare_batch_requests()
        .times(1)
        .returning(|_, _, _, _, _, _| Ok(crate::PrepareResult::default()));

    // Initializing Shutdown Signal
    let (_graceful_tx, graceful_rx) = watch::channel(());

    let mut node_config = RaftNodeConfig::default();
    node_config.raft.batching.max_batch_size = 1; // Immediately flush

    let context = MockBuilder::new(graceful_rx)
        .with_db_path("/tmp/test_handle_client_read_encounters_higher_term")
        .with_replication_handler(replication_handler)
        .with_node_config(node_config)
        .build_context();

    let mut state = LeaderState::<MockTypeConfig>::new(1, context.node_config.clone());
    // Pre-set commit_index = 1 so read_index=1 > last_applied=0 → read deferred to pending_reads
    state.update_commit_index(1).expect("should succeed");

    // Prepare request
    let keys = vec![safe_kv_bytes(1)];
    let client_read_request = ClientReadRequest {
        client_id: 1,
        consistency_policy: Some(ReadConsistencyPolicy::LinearizableRead),
        keys,
    };
    let (resp_tx, resp_rx) = oneshot::channel();
    let cmd = ClientCmd::Read(client_read_request, resp_tx);

    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();

    // Push to buffer and flush: read deferred to pending_reads[1]
    state.push_client_cmd(cmd, &context);
    state.flush_cmd_buffers(&context, &internal_event_tx).await.ok();

    // Simulate peer responding with higher term → triggers step-down
    let higher_term_resp = AppendEntriesResponse {
        node_id: 2,
        term: 10, // higher than leader_term=1
        result: None,
    };
    let transition = state
        .handle_append_result(2, Ok(higher_term_resp), &context, &internal_event_tx)
        .await;
    assert!(transition.is_ok(), "{transition:?}");

    // Validation criteria 1: Leader commit should remain unchanged
    assert_eq!(state.shared_state().commit_index, 1);

    // Validation criteria 2: the leader asks the Raft loop to become Follower, no leader known
    assert!(matches!(
        transition,
        Ok(Some(crate::RoleTransition::Follower {
            leader_id: None,
            ..
        }))
    ));

    // Drain pending reads (step-down cleanup) → sends Unavailable to clients
    state.drain_read_buffer().expect("drain should succeed");

    // Validation criteria 3: Client receives error via response channel
    assert!(resp_rx.await.unwrap().is_err());
}

// ============================================================================
// Snapshot Event Tests
// ============================================================================

/// Test rejecting InstallSnapshotChunk event (leader should not receive this)
///
/// # Test Scenario
/// Leader receives InstallSnapshotChunk event, which is invalid for leader role.
///
/// # Given
/// - Leader state
/// - InstallSnapshotChunk event with test snapshot stream
///
/// # When
/// - Leader handles InstallSnapshotChunk event
///
/// # Then
/// - Event handling returns error
/// - Client receives PermissionDenied error
/// - No role transition events sent
#[tokio::test]
#[traced_test]
async fn test_handle_install_snapshot_returns_permission_denied() {
    // Initializing Shutdown Signal
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let context = MockBuilder::new(graceful_rx)
        .with_db_path("/tmp/test_handle_install_snapshot_returns_permission_denied")
        .build_context();

    let mut state = LeaderState::<MockTypeConfig>::new(1, context.node_config());
    let (resp_tx, resp_rx) = oneshot::channel();

    let (tx, rx) = mpsc::channel(32);
    tx.send(create_test_chunk(0, b"chunk0", 1, 1, 2)).await.unwrap();
    drop(tx);
    let inbound_event = InboundEvent::InstallSnapshotChunk(rx, resp_tx);

    let (internal_event_tx, mut internal_event_rx) = mpsc::unbounded_channel();
    assert!(
        state
            .handle_inbound_event(inbound_event, &context, internal_event_tx)
            .await
            .is_err()
    );

    // Validation criteria 1: The response should return an error
    // Assert that resp_rx receives permission_denied
    let e = resp_rx.await.unwrap().unwrap_err();
    assert!(matches!(e.code(), Code::PermissionDenied));

    // Validation criteria 2: No internal event should be triggered
    assert!(internal_event_rx.try_recv().is_err());
}

// ============================================================================
// Role Transition Drain Tests (T3)
// ============================================================================

/// Test that pending_reads are drained with Unavailable on leader stepdown
///
/// # Test Scenario
/// Leader has linearizable reads registered in pending_reads (slow path, awaiting
/// ApplyCompleted). When the leader steps down, drain_read_buffer must release all
/// pending reads with an Unavailable error to prevent clients from hanging forever.
///
/// # Given
/// - Leader with a linearizable read in pending_reads (quorum succeeded, SM not yet applied)
/// - No ApplyCompleted event arrives (simulates stepdown before SM catches up)
///
/// # When
/// - drain_read_buffer() is called (triggered by BecomeFollower / BecomeCandidate)
///
/// # Then
/// - pending_reads is empty after drain
/// - Client receives Unavailable error (not a hang)
#[tokio::test]
#[traced_test]
async fn test_drain_read_buffer_clears_pending_reads_on_stepdown() {
    use tonic::Code;

    // Given: Leader with commit_index=3 pre-set so read_index=3 > last_applied=0 → deferred
    let mut replication_handler = MockReplicationCore::new();
    replication_handler
        .expect_prepare_batch_requests()
        .times(1)
        .returning(|_, _, _, _, _, _| Ok(crate::PrepareResult::default()));

    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut node_config = RaftNodeConfig::default();
    node_config.raft.batching.max_batch_size = 1;

    let context = MockBuilder::new(graceful_rx)
        .with_db_path("/tmp/test_drain_read_buffer_clears_pending_reads_on_stepdown")
        .with_replication_handler(replication_handler)
        .with_node_config(node_config)
        .build_context();

    let mut state = LeaderState::<MockTypeConfig>::new(1, context.node_config.clone());
    // noop committed — leader is ready to serve linearizable reads.
    state.noop_log_id = Some(1);
    // Pre-set commit_index = 3 so read_index=max(3,1)=3 > last_applied=0 → read deferred to
    // pending_reads
    state.update_commit_index(3).expect("should succeed");

    // Push a linearizable read and flush: quorum succeeds, last_applied(0) < read_index(3)
    // → read enters pending_reads (slow path), no ApplyCompleted will arrive
    let (resp_tx, mut resp_rx) = oneshot::channel();
    let cmd = ClientCmd::Read(
        ClientReadRequest {
            client_id: 1,
            keys: vec![safe_kv_bytes(1)],
            consistency_policy: Some(ReadConsistencyPolicy::LinearizableRead),
        },
        resp_tx,
    );
    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();
    state.push_client_cmd(cmd, &context);
    state
        .flush_cmd_buffers(&context, &internal_event_tx)
        .await
        .expect("flush should succeed");

    // Verify: read is now in pending_reads, not yet served
    assert!(
        !state.pending_reads.is_empty(),
        "read should be in pending_reads before stepdown"
    );
    assert!(
        resp_rx.try_recv().is_err(),
        "response should not be ready before ApplyCompleted"
    );

    // When: leader steps down → drain_read_buffer clears pending_reads
    state.drain_read_buffer().expect("drain should succeed");

    // Then: pending_reads is empty
    assert!(
        state.pending_reads.is_empty(),
        "pending_reads must be empty after drain"
    );

    // Then: client receives Unavailable (not a hang)
    let err = resp_rx.await.unwrap().unwrap_err();
    assert_eq!(
        err.code(),
        Code::Unavailable,
        "drained reads must get Unavailable error"
    );
}

// ============================================================================
// StepDownSelfRemoved Tests
// ============================================================================

/// Leader receives StepDownSelfRemoved → sends BecomeFollower and returns Ok.
///
/// Per Raft protocol, after a leader commits its own removal from the cluster
/// it must immediately step down to Follower. This test verifies:
/// 1. handle_self_removed returns Ok
/// 2. It asks the Raft loop to become Follower with no known leader
#[tokio::test]
async fn test_step_down_self_removed_sends_become_follower() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let raft_context = mock_raft_context("/tmp/test_step_down_self_removed", graceful_rx, None);

    let node_config = raft_context.node_config();
    let mut leader_state = LeaderState::<MockTypeConfig>::new(1, node_config);

    let transition = leader_state.handle_self_removed();

    assert!(
        matches!(
            transition,
            Ok(Some(crate::RoleTransition::Follower {
                leader_id: None,
                replay: None,
            }))
        ),
        "removal must ask the Raft loop to become Follower with no leader, got: {transition:?}"
    );
}

// ============================================================================
// ClusterConf current_leader_id Correctness Tests
// ============================================================================

/// Leader must NOT expose its own ID via ClusterConf before noop is committed.
///
/// # Problem (root cause of `leader_failover_cas_standalone` flakiness)
/// After election, `From<CandidateState>` immediately calls `set_current_leader(self.node_id())`.
/// At this point `noop_log_id = None` — the leader has not yet confirmed quorum readiness.
/// If ClusterConf returns `current_leader_id = Some(id)` at this point, clients (via
/// `probe_endpoint`) will route requests to this leader, which then rejects them with
/// `LeaderNotReady: noop not committed`. The correct behaviour: return `None` until noop commits.
///
/// # Contract
/// `retrieve_cluster_membership_config` must receive `None` when `noop_log_id = None`.
///
/// # Test status: FAILS before fix, PASSES after fix
#[tokio::test]
#[traced_test]
async fn test_cluster_conf_hides_leader_id_when_noop_not_committed() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut context = mock_raft_context(
        "/tmp/test_cluster_conf_hides_leader_id_noop_none",
        graceful_rx,
        None,
    );

    let mut membership = create_mock_membership();
    // Assert: the argument passed must be None — leader must not expose itself before noop
    membership
        .expect_retrieve_cluster_membership_config()
        .times(1)
        .with(mockall::predicate::eq(None::<u32>))
        .returning(|_| ClusterMembership {
            version: 1,
            nodes: vec![],
            current_leader_id: None,
        });
    context.membership = Arc::new(membership);

    let mut state = LeaderState::<MockTypeConfig>::new(1, context.node_config.clone());
    // Simulate what From<CandidateState> does: current_leader set immediately after election
    state.shared_state.set_current_leader(1);
    // noop_log_id = None (default) — noop not yet committed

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
    let _ = resp_rx.await.unwrap().unwrap();
    // If mock assertion passes (no panic), the fix is working correctly
}

/// Leader must expose its own ID via ClusterConf once noop is committed.
///
/// After noop commits, `noop_log_id = Some(index)` — the leader has confirmed quorum
/// and is ready to serve clients. ClusterConf must return `current_leader_id = Some(id)`
/// so clients can route requests correctly without unnecessary retries.
///
/// # Contract
/// `retrieve_cluster_membership_config` must receive `Some(node_id)` when `noop_log_id = Some(_)`.
///
/// # Test status: PASSES before and after fix (this is the expected stable-leader behaviour)
#[tokio::test]
#[traced_test]
async fn test_cluster_conf_exposes_leader_id_after_noop_committed() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut context = mock_raft_context(
        "/tmp/test_cluster_conf_exposes_leader_id_noop_committed",
        graceful_rx,
        None,
    );

    let mut membership = create_mock_membership();
    // Assert: once noop is committed the argument must be Some(1)
    membership
        .expect_retrieve_cluster_membership_config()
        .times(1)
        .with(mockall::predicate::eq(Some(1u32)))
        .returning(|_| ClusterMembership {
            version: 1,
            nodes: vec![],
            current_leader_id: Some(1),
        });
    context.membership = Arc::new(membership);

    let mut state = LeaderState::<MockTypeConfig>::new(1, context.node_config.clone());
    state.shared_state.set_current_leader(1);
    state.noop_log_id = Some(1); // noop committed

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
        Some(1),
        "leader must be visible after noop commits"
    );
}

/// Leader ClusterConf transitions from hiding to exposing leader ID exactly when noop commits.
///
/// Tests the full state machine across two successive ClusterConf calls on the same leader:
///   1. Pre-noop:  noop_log_id = None    → must pass None    to retrieve_cluster_membership_config
///   2. Post-noop: noop_log_id = Some(1) → must pass Some(1) to retrieve_cluster_membership_config
///
/// This verifies the leader stops hiding its identity exactly at noop commit — not one tick
/// earlier (causes LeaderNotReady) and not one tick later (causes stale routing).
///
/// # Test status: FAILS before fix (first call sends Some(1), not None), PASSES after fix
#[tokio::test]
#[traced_test]
async fn test_cluster_conf_leader_id_transitions_after_noop_commits() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut context = mock_raft_context(
        "/tmp/test_cluster_conf_leader_id_transitions",
        graceful_rx,
        None,
    );

    let mut seq = mockall::Sequence::new();
    let mut membership = create_mock_membership();

    // First call (pre-noop): must receive None
    membership
        .expect_retrieve_cluster_membership_config()
        .times(1)
        .in_sequence(&mut seq)
        .with(mockall::predicate::eq(None::<u32>))
        .returning(|_| ClusterMembership {
            version: 1,
            nodes: vec![],
            current_leader_id: None,
        });
    // Second call (post-noop): must receive Some(1)
    membership
        .expect_retrieve_cluster_membership_config()
        .times(1)
        .in_sequence(&mut seq)
        .with(mockall::predicate::eq(Some(1u32)))
        .returning(|_| ClusterMembership {
            version: 1,
            nodes: vec![],
            current_leader_id: Some(1),
        });
    context.membership = Arc::new(membership);

    let mut state = LeaderState::<MockTypeConfig>::new(1, context.node_config.clone());
    state.shared_state.set_current_leader(1);

    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();

    // Call 1: noop_log_id = None (pre-noop)
    let (resp_tx1, resp_rx1) = oneshot::channel();
    assert!(
        state
            .handle_inbound_event(
                InboundEvent::ClusterConf(MetadataRequest {}, resp_tx1),
                &context,
                internal_event_tx.clone(),
            )
            .await
            .is_ok()
    );
    let m1 = resp_rx1.await.unwrap().unwrap();
    assert_eq!(
        m1.current_leader_id, None,
        "leader must be hidden before noop commits"
    );

    // Noop commits — leader is now ready
    state.noop_log_id = Some(1);

    // Call 2: noop_log_id = Some(1) (post-noop)
    let (resp_tx2, resp_rx2) = oneshot::channel();
    assert!(
        state
            .handle_inbound_event(
                InboundEvent::ClusterConf(MetadataRequest {}, resp_tx2),
                &context,
                internal_event_tx,
            )
            .await
            .is_ok()
    );
    let m2 = resp_rx2.await.unwrap().unwrap();
    assert_eq!(
        m2.current_leader_id,
        Some(1),
        "leader must be visible after noop commits"
    );
}

/// Test: Leader routes JoinCluster through handle_inbound_event to handle_join_cluster.
///
/// Exercises the InboundEvent::JoinCluster dispatch arm in handle_inbound_event.
/// Uses a node that already exists in the cluster to trigger an early-return path
/// in handle_join_cluster without requiring full replication mock setup.
///
/// Expected:
/// - sender receives Err(FailedPrecondition) — NodeAlreadyExists
/// - handle_inbound_event propagates the non-fatal error (swallowed at dispatch layer)
#[tokio::test]
async fn test_leader_join_cluster_dispatched_via_handle_inbound_event() {
    use d_engine_proto::server::cluster::JoinRequest;

    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut context =
        mock_raft_context("/tmp/test_leader_join_cluster_dispatch", graceful_rx, None);

    let mut membership = create_mock_membership();
    // Node 5 already in cluster → handle_join_cluster returns early via send_join_error
    membership.expect_contains_node().returning(|_| true);
    context.membership = Arc::new(membership);

    let mut state = LeaderState::<MockTypeConfig>::new(1, context.node_config());

    let (resp_tx, resp_rx) = oneshot::channel();
    let request = JoinRequest {
        node_id: 5,
        address: "10.0.0.5:50051".to_string(),
        node_role: d_engine_proto::common::NodeRole::Learner.into(),
        status: d_engine_proto::common::NodeStatus::Promotable as i32,
    };
    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();

    let result = state
        .handle_inbound_event(
            InboundEvent::JoinCluster(request, resp_tx),
            &context,
            internal_event_tx,
        )
        .await;

    // handle_join_cluster returns Err(NodeAlreadyExists) — non-fatal, swallowed by dispatch
    assert!(
        result.is_err(),
        "NodeAlreadyExists must propagate out of handle_inbound_event"
    );

    let response = resp_rx.await.expect("sender must reply");
    assert!(response.is_err(), "client must receive an error response");
    assert_eq!(response.unwrap_err().code(), Code::FailedPrecondition);
}
