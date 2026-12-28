//! Tests for leader state snapshot creation and management
//!
//! This module tests snapshot creation, snapshot completion handling,
//! log purging, and peer purge progress tracking.

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use d_engine_proto::common::LogId;
use d_engine_proto::common::NodeRole;
use d_engine_proto::server::storage::SnapshotMetadata;
use mockall::predicate::eq;
use tokio::sync::mpsc;
use tokio::sync::watch;

use crate::InternalEvent;
use crate::MockPurgeExecutor;
use crate::MockStateMachineHandler;
use crate::NewCommitData;
use crate::SnapshotError;
use crate::config::RaftNodeConfig as CoreRaftNodeConfig;
use crate::raft_role::leader_state::LeaderState;
use crate::role_state::RaftRoleState;
use crate::test_utils::mock::MockBuilder;
use crate::test_utils::mock::MockTypeConfig;
use crate::test_utils::mock::mock_raft_log;

// ============================================================================
// CreateSnapshot Event Tests
// ============================================================================

/// Test that snapshot creation is started, and duplicate requests are ignored while in progress
///
/// # Test Scenario
/// Leader receives CreateSnapshotEvent and starts snapshot creation.
/// While snapshot is in progress, duplicate requests should be ignored.
///
/// # Given
/// - Leader with no snapshot in progress
///
/// # When
/// - First CreateSnapshotEvent is received
/// - Second CreateSnapshotEvent is received (while first is in progress)
///
/// # Then
/// - First event sets snapshot_in_progress flag to true
/// - Second event is ignored (no panic, no duplicate task)
/// - Flag remains true throughout
#[tokio::test]
async fn test_create_snapshot_event_starts_and_ignores_duplicates() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let context = MockBuilder::new(graceful_rx).build_context();

    let mut state = LeaderState::<MockTypeConfig>::new(1, context.node_config());

    // Initially, no snapshot in progress
    assert!(!state.snapshot_in_progress.load(Ordering::SeqCst));

    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();

    // First event should set the flag and spawn the task
    state
        .handle_create_snapshot(&context, &internal_event_tx)
        .await
        .expect("Should start snapshot creation");
    assert!(state.snapshot_in_progress.load(Ordering::SeqCst));

    // Second event should be ignored (flag still set)
    state
        .handle_create_snapshot(&context, &internal_event_tx)
        .await
        .expect("Should ignore duplicate snapshot creation");
    // Still true, no panic, no duplicate task
    assert!(state.snapshot_in_progress.load(Ordering::SeqCst));
}

/// Runs `handle_apply_completed` on a leader whose state machine handler answers `should_snapshot`
/// with `should_snapshot`, and returns the events the leader sent.
async fn events_after_apply(should_snapshot: bool) -> Vec<InternalEvent> {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut handler = MockStateMachineHandler::new();
    handler
        .expect_should_snapshot()
        .with(eq(NewCommitData {
            new_commit_index: 100,
            role: NodeRole::Leader as i32,
            current_term: 1,
        }))
        .times(1)
        .returning(move |_| should_snapshot);
    let context = MockBuilder::new(graceful_rx)
        .with_state_machine_handler(handler)
        .build_context();
    let mut state = LeaderState::<MockTypeConfig>::new(1, context.node_config());
    let (internal_event_tx, mut internal_event_rx) = mpsc::unbounded_channel();

    state
        .handle_apply_completed(100, vec![], &context, &internal_event_tx)
        .await
        .expect("the leader handles ApplyCompleted");

    std::iter::from_fn(|| internal_event_rx.try_recv().ok()).collect()
}

/// A leader snapshots its own state once enough entries are applied. Without this its log is
/// never purged and grows until the node runs out of memory.
#[tokio::test]
async fn test_apply_completed_triggers_snapshot_when_condition_met() {
    let events = events_after_apply(true).await;
    assert!(
        matches!(events.as_slice(), [InternalEvent::CreateSnapshotEvent]),
        "expected exactly one CreateSnapshotEvent, got {events:?}"
    );
}

/// Below the threshold the leader must not snapshot, or every apply would pay for one.
#[tokio::test]
async fn test_apply_completed_does_not_trigger_snapshot_when_condition_not_met() {
    let events = events_after_apply(false).await;
    assert!(events.is_empty(), "expected no event, got {events:?}");
}

/// Test that snapshot_in_progress is reset after SnapshotCreated event
///
/// # Test Scenario
/// Leader completes snapshot creation (success or error).
/// The snapshot_in_progress flag should be reset in both cases.
///
/// # Given
/// - Leader with snapshot_in_progress = true
///
/// # When
/// - SnapshotCreated event is received (success case)
/// - SnapshotCreated event is received (error case)
///
/// # Then
/// - Flag is reset to false in success case
/// - Flag is reset to false in error case
#[tokio::test]
async fn test_snapshot_in_progress_flag_reset_on_created_event() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let mut raft_log = mock_raft_log();
    // retained_log_entries defaults to 100, so a snapshot at index 200 purges
    // up to 200 - 100 = 100; the purge path must query entry_term(100).
    raft_log
        .expect_entry_term()
        .withf(|&idx| idx == 100)
        .times(1)
        .returning(|_| Some(1));
    let context = MockBuilder::new(graceful_rx).with_raft_log(raft_log).build_context();

    let mut state = LeaderState::<MockTypeConfig>::new(1, context.node_config());
    state.snapshot_in_progress.store(true, Ordering::SeqCst);

    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();

    // Success case
    let _ = state
        .handle_snapshot_created(
            Ok((
                SnapshotMetadata {
                    last_included: Some(LogId {
                        term: 1,
                        index: 200,
                    }),
                    checksum: "abc".into(),
                },
                PathBuf::from("/tmp/fake"),
            )),
            &context,
            &internal_event_tx,
        )
        .await;
    assert!(!state.snapshot_in_progress.load(Ordering::SeqCst));

    // Error case
    state.snapshot_in_progress.store(true, Ordering::SeqCst);
    let _ = state
        .handle_snapshot_created(
            Err(SnapshotError::OperationFailed("fail".into()).into()),
            &context,
            &internal_event_tx,
        )
        .await;
    assert!(!state.snapshot_in_progress.load(Ordering::SeqCst));
}

/// Test that CreateSnapshotEvent returns immediately and does not block
///
/// # Test Scenario
/// Leader receives CreateSnapshotEvent and should return quickly
/// without waiting for the actual snapshot creation to complete.
///
/// # Given
/// - Leader ready to create snapshot
///
/// # When
/// - CreateSnapshotEvent is handled
///
/// # Then
/// - Event handling returns in < 100ms (non-blocking)
#[tokio::test]
async fn test_create_snapshot_event_is_non_blocking() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let context = MockBuilder::new(graceful_rx).build_context();
    let mut state = LeaderState::<MockTypeConfig>::new(1, context.node_config());

    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();

    let start = std::time::Instant::now();
    let _ = state.handle_create_snapshot(&context, &internal_event_tx).await;
    let elapsed = start.elapsed();

    // Should return quickly (not wait for snapshot)
    assert!(elapsed < std::time::Duration::from_millis(100));
}

// ============================================================================
// SnapshotCreated Event Tests
// ============================================================================

/// Test handling SnapshotCreated with transport error
///
/// # Test Scenario
/// Leader completes snapshot creation but encounters transport error
/// when sending purge requests to peers.
///
/// # Given
/// - Leader with completed snapshot
/// - Mock transport returns error
///
/// # When
/// - SnapshotCreated event is handled
///
/// # Then
/// - Event handling returns error
/// - No role transition events sent
/// - snapshot_in_progress flag is reset
#[test]
fn test_handle_log_purge_completed() {
    let mut state = LeaderState::<MockTypeConfig>::new(1, Arc::new(CoreRaftNodeConfig::default()));
    state.last_purged_index = Some(LogId {
        term: 1,
        index: 100,
    });

    // Test updating to a higher index
    state
        .handle_log_purge_completed(LogId {
            term: 1,
            index: 150,
        })
        .unwrap();
    assert_eq!(
        state.last_purged_index,
        Some(LogId {
            term: 1,
            index: 150
        })
    );

    // Test updating to a lower index (should be ignored)
    state
        .handle_log_purge_completed(LogId {
            term: 1,
            index: 120,
        })
        .unwrap();
    assert_eq!(
        state.last_purged_index,
        Some(LogId {
            term: 1,
            index: 150
        })
    );

    // Test first purge
    state.last_purged_index = None;
    state.scheduled_purge_upto = Some(LogId { term: 1, index: 50 });
    state.handle_log_purge_completed(LogId { term: 1, index: 50 }).unwrap();
    assert_eq!(state.last_purged_index, Some(LogId { term: 1, index: 50 }));
    assert!(
        state.scheduled_purge_upto.is_none(),
        "handle_log_purge_completed must clear scheduled_purge_upto after successful purge"
    );
}

// ============================================================================
// Purge Boundary Tests (#415 fix — log retention decoupled from snapshot label)
// ============================================================================

/// Purge boundary must be last_included.index - retained_log_entries.
///
/// # Purpose
/// Log retention is decoupled from the snapshot label.
/// After a truthful snapshot at last_included=100, the leader must purge only up to
/// index 90 (given retained=10), keeping entries 91~100 available for lagging followers
/// to catch up via AppendEntries instead of InstallSnapshot.
/// The purge boundary is computed in handle_snapshot_created using entry_term from the
/// actual log — no term is fabricated.
///
/// # Criteria
/// - last_included = LogId { index: 100, term: 2 }
/// - retained_log_entries = 10
/// - raft_log.entry_term(90) returns Some(1)  (entry 90 was written in term 1)
/// - commit_index = 200  (ensures can_purge_logs returns true)
///
/// # Expected
/// - state.scheduled_purge_upto == Some(LogId { index: 90, term: 1 })
/// - entry_term is queried with index 90
/// - no LogId with a fabricated term is constructed
#[tokio::test]
async fn test_purge_boundary_is_last_included_minus_retained_log_entries() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();

    // entry_term(90) → Some(1): entry 90 was written in term 1, not term 2
    // withf(idx == 90) also verifies the correct purge boundary index is queried
    let mut raft_log = mock_raft_log();
    raft_log
        .expect_entry_term()
        .withf(|&idx| idx == 90)
        .times(1)
        .returning(|_| Some(1));

    // retained_log_entries = 10 → purge_upto_index = 100 - 10 = 90
    let mut nc = CoreRaftNodeConfig::default();
    nc.raft.snapshot.retained_log_entries = 10;

    let context = MockBuilder::new(graceful_rx)
        .with_raft_log(raft_log)
        .with_node_config(nc)
        .build_context();

    let mut state = LeaderState::<MockTypeConfig>::new(1, context.node_config());
    // commit_index must be > last_included.index (100) for can_purge_logs to return true
    state.update_commit_index(200).unwrap();

    let _ = state
        .handle_snapshot_created(
            Ok((
                SnapshotMetadata {
                    last_included: Some(LogId {
                        term: 2,
                        index: 100,
                    }),
                    checksum: "abc".into(),
                },
                PathBuf::from("/tmp/fake"),
            )),
            &context,
            &internal_event_tx,
        )
        .await;

    // Purge boundary = last_included.index - retained = 90
    // term comes from entry_term(90) = 1 — NOT the fabricated term=2 from last_included
    assert_eq!(
        state.scheduled_purge_upto,
        Some(LogId { term: 1, index: 90 })
    );
}

/// Purge is skipped entirely when retained_log_entries >= last_included.index.
///
/// # Purpose
/// Guards the saturating_sub(retained) == 0 branch. When the cluster is still young
/// (e.g., only 5 entries written) and retained_log_entries >= last_included.index,
/// the computed purge_upto_index underflows to 0. The code must detect this and skip
/// the purge — not schedule a no-op, not call entry_term, not panic.
///
/// # Criteria
/// - last_included = LogId { index: 5, term: 1 }
/// - retained_log_entries = 10  (10 >= 5 → saturating_sub = 0)
/// - commit_index = 200
///
/// # Expected
/// - state.scheduled_purge_upto remains None
/// - raft_log.entry_term is NOT called
/// - purge_executor.execute_purge is NOT called
#[tokio::test]
async fn test_purge_skipped_when_retained_exceeds_last_included_index() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();

    let mut raft_log = mock_raft_log();
    raft_log.expect_entry_term().times(0).returning(|_| Some(1));

    let mut purge_executor = MockPurgeExecutor::new();
    purge_executor.expect_execute_purge().times(0).returning(|_| Ok(()));

    let mut nc = CoreRaftNodeConfig::default();
    nc.raft.snapshot.retained_log_entries = 10;

    let context = MockBuilder::new(graceful_rx)
        .with_raft_log(raft_log)
        .with_purge_executor(purge_executor)
        .with_node_config(nc)
        .build_context();

    let mut state = LeaderState::<MockTypeConfig>::new(1, context.node_config());
    // commit_index must be > last_included.index (100) for can_purge_logs to return true
    state.update_commit_index(200).unwrap();

    let _ = state
        .handle_snapshot_created(
            Ok((
                SnapshotMetadata {
                    last_included: Some(LogId { term: 1, index: 5 }),
                    checksum: "abc".into(),
                },
                PathBuf::from("/tmp/fake"),
            )),
            &context,
            &internal_event_tx,
        )
        .await;

    assert_eq!(state.scheduled_purge_upto, None);
}

/// Purge advances to last_included.index - 1 when retained_log_entries is at minimum (1).
///
/// # Purpose
/// Validates the minimum-retained case. retained_log_entries = 1 (the minimum allowed
/// value) means exactly one trailing entry is kept for replication continuity.
/// The purge boundary is last_included.index - 1.
///
/// # Criteria
/// - last_included = LogId { index: 100, term: 2 }
/// - retained_log_entries = 1
/// - raft_log.entry_term(99) returns Some(2)
/// - commit_index = 200
///
/// # Expected
/// - state.scheduled_purge_upto == Some(LogId { index: 99, term: 2 })
#[tokio::test]
async fn test_purge_boundary_with_minimum_retained_log_entries() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();

    let mut raft_log = mock_raft_log();
    raft_log
        .expect_entry_term()
        .withf(|&idx| idx == 99)
        .times(1)
        .returning(|_| Some(2));

    let mut purge_executor = MockPurgeExecutor::new();
    purge_executor.expect_execute_purge().times(1).returning(|_| Ok(()));

    let mut nc = CoreRaftNodeConfig::default();
    nc.raft.snapshot.retained_log_entries = 1;

    let context = MockBuilder::new(graceful_rx)
        .with_raft_log(raft_log)
        .with_purge_executor(purge_executor)
        .with_node_config(nc)
        .build_context();

    let mut state = LeaderState::<MockTypeConfig>::new(1, context.node_config());
    // commit_index must be > last_included.index (100) for can_purge_logs to return true
    state.update_commit_index(200).unwrap();

    let _ = state
        .handle_snapshot_created(
            Ok((
                SnapshotMetadata {
                    last_included: Some(LogId {
                        term: 2,
                        index: 100,
                    }),
                    checksum: "abc".into(),
                },
                PathBuf::from("/tmp/fake"),
            )),
            &context,
            &internal_event_tx,
        )
        .await;

    assert_eq!(
        state.scheduled_purge_upto,
        Some(LogId { term: 2, index: 99 })
    );
}

/// Purge is skipped when entry_term returns None for the computed purge boundary.
///
/// # Purpose
/// Protocol safety guard: the purge boundary requires a valid
/// LogId { index, term }. If raft_log.entry_term(purge_upto_index) returns None
/// (entry already purged or out of range), fabricating a LogId with term=0 would
/// violate the Raft protocol — term=0 is the sentinel for "never voted" and must
/// never appear in a LogId. The correct behavior is to skip this purge cycle;
/// the next snapshot cycle will recompute a valid boundary.
///
/// # Criteria
/// - last_included = LogId { index: 100, term: 2 }
/// - retained_log_entries = 10  (purge_upto_index = 90)
/// - raft_log.entry_term(90) returns None
/// - commit_index = 200
///
/// # Expected
/// - state.scheduled_purge_upto remains None
/// - purge_executor.execute_purge is NOT called
/// - no LogId with term=0 is constructed
#[tokio::test]
async fn test_purge_skipped_when_entry_term_returns_none() {
    let (_graceful_tx, graceful_rx) = watch::channel(());
    let (internal_event_tx, _internal_event_rx) = mpsc::unbounded_channel();

    let mut raft_log = mock_raft_log();
    raft_log
        .expect_entry_term()
        .withf(|&idx| idx == 90)
        .times(1)
        .returning(|_| None);

    let mut purge_executor = MockPurgeExecutor::new();
    purge_executor.expect_execute_purge().times(0).returning(|_| Ok(()));

    let mut nc = CoreRaftNodeConfig::default();
    nc.raft.snapshot.retained_log_entries = 10;

    let context = MockBuilder::new(graceful_rx)
        .with_raft_log(raft_log)
        .with_purge_executor(purge_executor)
        .with_node_config(nc)
        .build_context();

    let mut state = LeaderState::<MockTypeConfig>::new(1, context.node_config());
    // commit_index must be > last_included.index (100) for can_purge_logs to return true
    state.update_commit_index(200).unwrap();

    let _ = state
        .handle_snapshot_created(
            Ok((
                SnapshotMetadata {
                    last_included: Some(LogId {
                        term: 2,
                        index: 100,
                    }),
                    checksum: "abc".into(),
                },
                PathBuf::from("/tmp/fake"),
            )),
            &context,
            &internal_event_tx,
        )
        .await;

    assert_eq!(state.scheduled_purge_upto, None);
}
