//! After any failed write to the storage engine, the log is poisoned: the disk no longer matches
//! memory, so no later write may be accepted. The failed call reports the storage engine's own
//! error; every write after it is rejected as fatal, and the node stops.

use std::sync::Arc;

use d_engine_proto::common::Entry;
use d_engine_proto::common::LogId;

use crate::Error;
use crate::HardState;
use crate::MockStorageEngine;
use crate::MockTypeConfig;
use crate::RaftLogCore;
use crate::storage::raft_log::RaftLog;

fn entry(
    index: u64,
    term: u64,
) -> Entry {
    Entry {
        index,
        term,
        payload: None,
    }
}

/// Which storage call fails in a test; every other call succeeds.
#[derive(Clone, Copy, PartialEq)]
enum Fails {
    SaveHardState,
    PersistEntries,
    Truncate,
    Purge,
}

fn disk_full() -> std::io::Error {
    std::io::Error::other("disk full")
}

fn raft_log_where(fails: Fails) -> Arc<RaftLogCore<MockTypeConfig>> {
    let mut mock = MockStorageEngine::new();
    mock.expect_last_index().returning(|| 0);
    mock.expect_get_entries().returning(|_| Ok(vec![]));
    mock.expect_load_purge_boundary().returning(|| Ok(None));
    mock.expect_load_hard_state().returning(|| Ok(None));
    mock.expect_flush().returning(|| Ok(()));
    mock.expect_save_hard_state().returning(move |_| {
        if fails == Fails::SaveHardState {
            Err(disk_full())
        } else {
            Ok(())
        }
    });
    mock.expect_truncate().returning(move |_| {
        if fails == Fails::Truncate {
            Err(disk_full())
        } else {
            Ok(())
        }
    });
    mock.expect_purge().returning(move |_| {
        if fails == Fails::Purge {
            Err(disk_full())
        } else {
            Ok(())
        }
    });
    // PersistEntries fails only after the base log is written, so the test can set it up.
    let written = Arc::new(std::sync::atomic::AtomicBool::new(false));
    mock.expect_persist_entries().returning(move |_| {
        if fails == Fails::PersistEntries && written.swap(true, std::sync::atomic::Ordering::AcqRel)
        {
            Err(disk_full())
        } else {
            Ok(())
        }
    });
    RaftLogCore::<MockTypeConfig>::new(1, Arc::new(mock), None, 5000).expect("RaftLogCore::new")
}

/// The failed call reports the storage engine's error, the log is poisoned, and the next write
/// (here: saving a vote) is rejected as fatal instead of reaching the disk.
fn assert_poisoned_after<T: std::fmt::Debug>(
    raft_log: &RaftLogCore<MockTypeConfig>,
    result: crate::Result<T>,
    what: &str,
) {
    let err: Error = result.expect_err(&format!("{what}: the failure must be reported"));
    assert!(
        format!("{err:?}").contains("disk full"),
        "{what}: must keep the storage engine's message, got: {err:?}"
    );
    assert!(
        raft_log.is_poisoned(),
        "{what}: a failed write must poison the log"
    );

    let next = raft_log.save_hard_state(&HardState {
        current_term: 9,
        voted_for: None,
    });
    assert!(
        next.as_ref().is_err_and(Error::is_fatal),
        "{what}: a write after the failure must be rejected as fatal, got: {next:?}"
    );
}

#[tokio::test]
async fn test_save_hard_state_failure_poisons_the_log() {
    let raft_log = raft_log_where(Fails::SaveHardState);

    let result = raft_log.save_hard_state(&HardState {
        current_term: 2,
        voted_for: None,
    });

    assert_poisoned_after(&raft_log, result, "save_hard_state");
}

#[tokio::test]
async fn test_append_entries_persist_failure_poisons_the_log() {
    let raft_log = raft_log_where(Fails::PersistEntries);
    raft_log.append_entries(vec![entry(1, 1)]).await.unwrap();

    let result = raft_log.append_entries(vec![entry(2, 1)]).await;

    assert_poisoned_after(&raft_log, result, "append_entries");
}

/// A leader's entries conflict with this node's tail at index 3: the tail is removed first.
#[tokio::test]
async fn test_conflict_truncate_failure_poisons_the_log() {
    let raft_log = raft_log_where(Fails::Truncate);
    raft_log
        .append_entries(vec![entry(1, 1), entry(2, 1), entry(3, 1), entry(4, 1)])
        .await
        .unwrap();

    let result = raft_log
        .filter_out_conflicts_and_append(2, 1, vec![entry(3, 2), entry(4, 2)], 0)
        .await;

    assert_poisoned_after(&raft_log, result, "conflict truncate");
}

/// Same conflict, but removing the tail works and writing the leader's entries fails: the disk
/// now holds a shorter log than memory.
#[tokio::test]
async fn test_conflict_persist_failure_after_truncate_poisons_the_log() {
    let raft_log = raft_log_where(Fails::PersistEntries);
    raft_log
        .append_entries(vec![entry(1, 1), entry(2, 1), entry(3, 1), entry(4, 1)])
        .await
        .unwrap();

    let result = raft_log
        .filter_out_conflicts_and_append(2, 1, vec![entry(3, 2), entry(4, 2)], 0)
        .await;

    assert_poisoned_after(&raft_log, result, "conflict persist after truncate");
}

#[tokio::test]
async fn test_truncate_from_failure_poisons_the_log() {
    let raft_log = raft_log_where(Fails::Truncate);
    raft_log
        .append_entries(vec![entry(1, 1), entry(2, 1), entry(3, 1)])
        .await
        .unwrap();

    let result = raft_log.truncate_from(2).await;

    assert_poisoned_after(&raft_log, result, "truncate_from");
}

#[tokio::test]
async fn test_purge_failure_poisons_the_log() {
    let raft_log = raft_log_where(Fails::Purge);
    raft_log
        .append_entries(vec![entry(1, 1), entry(2, 1), entry(3, 1)])
        .await
        .unwrap();

    let result = raft_log.purge_logs_up_to(LogId { index: 2, term: 1 }).await;

    assert_poisoned_after(&raft_log, result, "purge");
}
