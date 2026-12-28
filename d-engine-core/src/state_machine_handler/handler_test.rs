use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use tempfile::tempdir;
use tracing_test::traced_test;

use crate::DefaultStateMachineHandler;
use crate::MockSnapshotPolicy;
use crate::MockStateMachine;
use crate::MockTypeConfig;
use crate::StateMachineHandler;
use crate::test_utils::snapshot_config;

// Case 1: normal update
#[test]
fn test_update_pending_case1() {
    // Init Handler
    let state_machine_mock = MockStateMachine::new();
    let handler = DefaultStateMachineHandler::<MockTypeConfig>::new(
        1,
        0,
        Arc::new(state_machine_mock),
        PathBuf::from("/tmp/test_update_pending_case1"),
        snapshot_config(PathBuf::from("/tmp/test_update_pending_case1")),
        MockSnapshotPolicy::new(),
    );
    handler.update_pending(1);
    assert_eq!(handler.pending_commit(), 1);
    handler.update_pending(10);
    assert_eq!(handler.pending_commit(), 10);
}

// Case 2: new commit < existing commit
#[test]
fn test_update_pending_case2() {
    // Init Handler
    let state_machine_mock = MockStateMachine::new();
    let handler = DefaultStateMachineHandler::<MockTypeConfig>::new(
        1,
        0,
        Arc::new(state_machine_mock),
        PathBuf::from("/tmp/test_update_pending_case2"),
        snapshot_config(PathBuf::from("/tmp/test_update_pending_case2")),
        MockSnapshotPolicy::new(),
    );
    handler.update_pending(10);
    assert_eq!(handler.pending_commit(), 10);

    handler.update_pending(7);
    assert_eq!(handler.pending_commit(), 10);
}
// Case 3: multi thread update
#[tokio::test]
#[traced_test]
async fn test_update_pending_case3() {
    // Init Handler
    let state_machine_mock = MockStateMachine::new();
    let handler = Arc::new(DefaultStateMachineHandler::<MockTypeConfig>::new(
        1,
        0,
        Arc::new(state_machine_mock),
        PathBuf::from("/tmp/test_update_pending_case3"),
        snapshot_config(PathBuf::from("/tmp/test_update_pending_case3")),
        MockSnapshotPolicy::new(),
    ));

    let mut tasks = vec![];
    for i in 1..=10 {
        let handler = handler.clone();
        tasks.push(tokio::spawn(async move {
            handler.update_pending(i);
        }));
    }
    futures::future::join_all(tasks).await;
    assert_eq!(handler.pending_commit(), 10);
}

// Case 1: pending commit is zero
#[test]
fn test_pending_range_case1() {
    // Init Handler
    let state_machine_mock = MockStateMachine::new();
    let handler = DefaultStateMachineHandler::<MockTypeConfig>::new(
        1,
        10,
        Arc::new(state_machine_mock),
        PathBuf::from("/tmp/test_pending_range_case1"),
        snapshot_config(PathBuf::from("/tmp/test_pending_range_case1")),
        MockSnapshotPolicy::new(),
    );
    assert_eq!(handler.pending_range(), None);
}

// Case 2: pending commit <= last_applied
#[test]
fn test_pending_range_case2() {
    // Init Handler
    let state_machine_mock = MockStateMachine::new();
    let handler = DefaultStateMachineHandler::<MockTypeConfig>::new(
        1,
        10,
        Arc::new(state_machine_mock),
        PathBuf::from("/tmp/test_pending_range_case2"),
        snapshot_config(PathBuf::from("/tmp/test_pending_range_case2")),
        MockSnapshotPolicy::new(),
    );
    handler.update_pending(7);
    handler.update_pending(10);
    assert_eq!(handler.pending_range(), None);
}

// Case 3: pending commit > last_applied
#[test]
fn test_pending_range_case3() {
    // Init Handler
    let state_machine_mock = MockStateMachine::new();
    let handler = DefaultStateMachineHandler::<MockTypeConfig>::new(
        1,
        10,
        Arc::new(state_machine_mock),
        PathBuf::from("/tmp/test_pending_range_case3"),
        snapshot_config(PathBuf::from("/tmp/test_pending_range_case3")),
        MockSnapshotPolicy::new(),
    );
    handler.update_pending(7);
    handler.update_pending(10);
    handler.update_pending(11);
    assert_eq!(handler.pending_range(), Some(11..=11));
}

mod wait_applied_tests {
    use super::*;
    use crate::MockSnapshotPolicy;
    use crate::MockStateMachine;
    use crate::MockTypeConfig;
    use crate::test_utils::snapshot_config;

    /// wait_applied returns immediately when last_applied is already >= target index.
    ///
    /// # Purpose
    /// Raft ReadIndex fast path: if the SM has already applied up to or past the target
    /// commit index, the read may proceed without suspending. Blocking unnecessarily
    /// would stall linearizable reads and degrade throughput.
    ///
    /// # Criteria
    /// - handler initialized with last_applied = 10
    /// - wait_applied(target = 5) called  (5 <= 10, already satisfied)
    ///
    /// # Expected
    /// - returns Ok(()) immediately (< 10ms, no suspension)
    #[tokio::test]
    async fn test_wait_applied_returns_immediately_when_already_applied() {
        let handler = DefaultStateMachineHandler::<MockTypeConfig>::new(
            1,
            10, // last_applied = 10
            Arc::new(MockStateMachine::new()),
            PathBuf::from("/tmp/test_wait_applied_fast_path"),
            snapshot_config(PathBuf::from("/tmp/test_wait_applied_fast_path")),
            MockSnapshotPolicy::new(),
        );

        let start = std::time::Instant::now();
        let result = handler.wait_applied(5, Duration::from_millis(100)).await;
        let elapsed = start.elapsed();

        assert!(
            result.is_ok(),
            "Should return Ok when target <= last_applied"
        );
        assert!(
            elapsed < Duration::from_millis(10),
            "Fast path must not suspend, actual: {elapsed:?}"
        );
    }

    /// wait_applied blocks until apply_chunk advances last_applied to the target index.
    ///
    /// # Purpose
    /// Raft ReadIndex blocking path: when the SM has not yet reached the commit index,
    /// the read must wait. A concurrent apply_chunk call advancing last_applied to the
    /// target must unblock the waiter at the correct index (not before, not after).
    ///
    /// # Criteria
    /// - handler starts with last_applied = 0
    /// - wait_applied(target = 5) is spawned concurrently
    /// - apply_chunk(entries 1..=5) is called from another task
    ///
    /// # Expected
    /// - wait_applied blocks until index 5 is applied
    /// - returns Ok(()) after unblocking
    /// - does not unblock at index 4 or earlier
    #[tokio::test]
    async fn test_wait_applied_blocks_until_target_index_reached() {
        use std::sync::atomic::AtomicBool;
        use std::sync::atomic::Ordering;

        let handler = Arc::new(DefaultStateMachineHandler::<MockTypeConfig>::new(
            1,
            0,
            Arc::new(MockStateMachine::new()),
            PathBuf::from("/tmp/test_wait_applied_blocking"),
            snapshot_config(PathBuf::from("/tmp/test_wait_applied_blocking")),
            MockSnapshotPolicy::new(),
        ));

        let completed = Arc::new(AtomicBool::new(false));
        let completed_clone = completed.clone();
        let h = handler.clone();

        tokio::spawn(async move {
            let _ = h.wait_applied(5, Duration::from_millis(500)).await;
            completed_clone.store(true, Ordering::SeqCst);
        });

        // Advance to 4 — waiter must remain blocked
        tokio::time::sleep(Duration::from_millis(5)).await;
        handler.test_simulate_apply(4);
        tokio::time::sleep(Duration::from_millis(15)).await;
        assert!(
            !completed.load(Ordering::SeqCst),
            "must not unblock at index 4"
        );

        // Advance to 5 — waiter must unblock
        handler.test_simulate_apply(5);
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(completed.load(Ordering::SeqCst), "must unblock at index 5");
    }

    /// Multiple concurrent waiters at different indices all wake correctly and independently.
    ///
    /// # Purpose
    /// Prevents starvation and validates the broadcast-style notify under concurrent load.
    /// The ReadIndex path can have many in-flight linearizable reads simultaneously,
    /// each waiting on a different commit index. Each waiter must wake exactly at its
    /// own threshold — no earlier, no later.
    ///
    /// # Criteria
    /// - 3 concurrent waiters: wait_applied(3), wait_applied(5), wait_applied(7)
    /// - apply_chunk progresses entry by entry: 1, 2, 3, 4, 5, 6, 7
    ///
    /// # Expected
    /// - waiter at 3 unblocks after index 3, not before
    /// - waiter at 5 unblocks after index 5, not before
    /// - waiter at 7 unblocks after index 7, not before
    /// - all 3 return Ok(())
    #[tokio::test]
    async fn test_wait_applied_multiple_waiters_all_wake_correctly() {
        use std::sync::atomic::AtomicBool;
        use std::sync::atomic::Ordering;

        let handler = Arc::new(DefaultStateMachineHandler::<MockTypeConfig>::new(
            1,
            0,
            Arc::new(MockStateMachine::new()),
            PathBuf::from("/tmp/test_wait_applied_multiple_waiters"),
            snapshot_config(PathBuf::from("/tmp/test_wait_applied_multiple_waiters")),
            MockSnapshotPolicy::new(),
        ));

        let (c3, c5, c7) = (
            Arc::new(AtomicBool::new(false)),
            Arc::new(AtomicBool::new(false)),
            Arc::new(AtomicBool::new(false)),
        );

        for (target, flag) in [(3u64, c3.clone()), (5, c5.clone()), (7, c7.clone())] {
            let h = handler.clone();
            tokio::spawn(async move {
                let _ = h.wait_applied(target, Duration::from_millis(500)).await;
                flag.store(true, Ordering::SeqCst);
            });
        }

        // Give spawned tasks a moment to enter their wait loops
        tokio::time::sleep(Duration::from_millis(5)).await;

        // Advance to 2 — no waiter should unblock
        handler.test_simulate_apply(2);
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert!(
            !c3.load(Ordering::SeqCst),
            "waiter@3 must not unblock at index 2"
        );
        assert!(
            !c5.load(Ordering::SeqCst),
            "waiter@5 must not unblock at index 2"
        );
        assert!(
            !c7.load(Ordering::SeqCst),
            "waiter@7 must not unblock at index 2"
        );

        // Advance to 3 — only waiter@3 should unblock
        handler.test_simulate_apply(3);
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(
            c3.load(Ordering::SeqCst),
            "waiter@3 must unblock at index 3"
        );
        assert!(
            !c5.load(Ordering::SeqCst),
            "waiter@5 must not unblock at index 3"
        );
        assert!(
            !c7.load(Ordering::SeqCst),
            "waiter@7 must not unblock at index 3"
        );

        // Advance to 5 — waiter@5 should unblock, waiter@7 still waiting
        handler.test_simulate_apply(5);
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(
            c5.load(Ordering::SeqCst),
            "waiter@5 must unblock at index 5"
        );
        assert!(
            !c7.load(Ordering::SeqCst),
            "waiter@7 must not unblock at index 5"
        );

        // Advance to 7 — waiter@7 unblocks
        handler.test_simulate_apply(7);
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(
            c7.load(Ordering::SeqCst),
            "waiter@7 must unblock at index 7"
        );
    }
}

// ── read_from_state_machine ──────────────────────────────────────────────────

fn handler_over(
    state_machine: MockStateMachine,
    temp_dir: &Path,
) -> DefaultStateMachineHandler<MockTypeConfig> {
    DefaultStateMachineHandler::new(
        1,
        0,
        Arc::new(state_machine),
        temp_dir.to_path_buf(),
        snapshot_config(temp_dir.to_path_buf()),
        MockSnapshotPolicy::new(),
    )
}

/// A state machine failure must come back as an error. Turning it into "no keys found" would
/// make a failing disk look like an empty database.
#[test]
fn test_read_from_state_machine_returns_the_state_machine_error() {
    let temp_dir = tempdir().unwrap();
    let mut state_machine = MockStateMachine::new();
    state_machine
        .expect_get_multi()
        .returning(|_| Err(std::io::Error::other("disk failure")));
    let handler = handler_over(state_machine, temp_dir.path());

    let err = handler
        .read_from_state_machine(vec![bytes::Bytes::from_static(b"k")])
        .expect_err("a failing state machine must not look like an empty one");

    assert!(format!("{err:?}").contains("disk failure"), "got: {err:?}");
}

/// Business scenario: the disk under a node fails while a client reads. A state machine reports
/// that as a plain `io::Error`; the client must receive the "storage I/O error" code and no
/// payload, so it can tell a failing disk from a missing key.
#[test]
fn test_state_machine_io_error_reaches_client_as_storage_io_error() {
    use crate::client::types::ClientResponse;
    use crate::client::types::ErrorCode;

    let temp_dir = tempdir().unwrap();
    let mut state_machine = MockStateMachine::new();
    state_machine
        .expect_get_multi()
        .returning(|_| Err(std::io::Error::other("disk failure")));
    let handler = handler_over(state_machine, temp_dir.path());

    let result = handler.read_from_state_machine(vec![bytes::Bytes::from_static(b"k")]);
    let response = ClientResponse::from_read(result);

    assert_eq!(response.error, ErrorCode::StorageIoError);
    assert!(response.result.is_none());
}

/// Keys that do not exist are left out; the others keep the order they were asked in. All keys
/// are read with one `get_multi` call, so they come from one consistent view.
#[test]
fn test_read_from_state_machine_skips_missing_keys_and_reads_one_view() {
    let temp_dir = tempdir().unwrap();
    let mut state_machine = MockStateMachine::new();
    state_machine.expect_get_multi().times(1).returning(|_| {
        Ok(vec![
            Some(bytes::Bytes::from_static(b"a")),
            None,
            Some(bytes::Bytes::from_static(b"c")),
        ])
    });
    let handler = handler_over(state_machine, temp_dir.path());

    let entries = handler
        .read_from_state_machine(vec![
            bytes::Bytes::from_static(b"k1"),
            bytes::Bytes::from_static(b"k2"),
            bytes::Bytes::from_static(b"k3"),
        ])
        .unwrap();

    let keys: Vec<_> = entries.iter().map(|e| e.key.clone()).collect();
    let values: Vec<_> = entries.iter().map(|e| e.value.clone()).collect();
    assert_eq!(
        keys,
        vec![
            bytes::Bytes::from_static(b"k1"),
            bytes::Bytes::from_static(b"k3")
        ]
    );
    assert_eq!(
        values,
        vec![
            bytes::Bytes::from_static(b"a"),
            bytes::Bytes::from_static(b"c")
        ]
    );
}
