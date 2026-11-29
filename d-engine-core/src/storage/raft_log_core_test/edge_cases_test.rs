use bytes::Bytes;
use d_engine_proto::common::Entry;
use d_engine_proto::common::EntryPayload;
use d_engine_proto::common::LogId;

use crate::storage::raft_log::RaftLog;
use crate::test_utils::RaftLogCoreTestContext;

#[tokio::test]
async fn test_empty_log_operations() {
    let ctx = RaftLogCoreTestContext::new("test_empty_log");

    assert!(ctx.raft_log.is_empty());
    assert_eq!(ctx.raft_log.first_entry_id(), 0);
    assert_eq!(ctx.raft_log.last_entry_id(), 0);
    assert!(ctx.raft_log.last_entry().is_none());
    assert_eq!(ctx.raft_log.get_entries_range(1..=10).unwrap().len(), 0);
    assert!(ctx.raft_log.first_index_for_term(1).is_none());
    assert!(ctx.raft_log.last_index_for_term(1).is_none());
}

#[tokio::test]
async fn test_single_entry_operations() {
    let ctx = RaftLogCoreTestContext::new("test_single_entry");

    // Append single entry
    let entry = Entry {
        index: 1,
        term: 1,
        payload: None,
    };
    ctx.raft_log.append_entries(vec![entry]).await.unwrap();

    assert_eq!(ctx.raft_log.first_entry_id(), 1);
    assert_eq!(ctx.raft_log.last_entry_id(), 1);
    assert_eq!(ctx.raft_log.first_index_for_term(1), Some(1));
    assert_eq!(ctx.raft_log.last_index_for_term(1), Some(1));

    // Purge should result in empty log
    ctx.raft_log.purge_logs_up_to(LogId { index: 1, term: 1 }).await.unwrap();

    assert!(ctx.raft_log.is_empty());
}

#[tokio::test]
async fn test_gap_handling_in_indexes() {
    let ctx = RaftLogCoreTestContext::new("test_gap_handling");

    // Create entries 1..=100
    for i in 1..=100 {
        let entry = Entry {
            index: i,
            term: 1,
            payload: None,
        };
        ctx.raft_log.append_entries(vec![entry]).await.unwrap();
    }

    // Create gaps by selective removal
    ctx.raft_log.remove_range(25..=75);

    // Verify boundaries are correct
    assert_eq!(ctx.raft_log.first_entry_id(), 1);
    assert_eq!(ctx.raft_log.last_entry_id(), 100);

    // Verify gaps are handled
    assert!(ctx.raft_log.entry(24).unwrap().is_some());
    assert!(ctx.raft_log.entry(25).unwrap().is_none());
    assert!(ctx.raft_log.entry(75).unwrap().is_none());
    assert!(ctx.raft_log.entry(76).unwrap().is_some());

    // Range queries should skip gaps
    let range = ctx.raft_log.get_entries_range(20..=80).unwrap();
    // 20-24 (5 entries) + 76-80 (5 entries) = 10 entries total
    assert_eq!(range.len(), 10, "Should have 10 entries: 20-24 and 76-80");

    // Verify content
    assert_eq!(range.first().unwrap().index, 20);
    assert_eq!(range.last().unwrap().index, 80);
}

#[tokio::test]
async fn test_extreme_boundary_conditions() {
    let ctx = RaftLogCoreTestContext::new("test_extreme_boundary_conditions");

    // Test with maximum index values
    let max_index = u64::MAX - 10;
    let entries = vec![
        Entry {
            index: max_index,
            term: 1,
            payload: Some(EntryPayload::command(Bytes::from(b"max_data".to_vec()))),
        },
        Entry {
            index: max_index + 1,
            term: 1,
            payload: Some(EntryPayload::command(Bytes::from(b"max_data+1".to_vec()))),
        },
    ];

    ctx.raft_log.append_entries(entries).await.unwrap();

    // Verify extreme values are handled correctly
    assert_eq!(ctx.raft_log.last_entry_id(), max_index + 1);
    assert!(ctx.raft_log.entry(max_index).unwrap().is_some());
    assert!(ctx.raft_log.entry(max_index + 1).unwrap().is_some());
}

// ── Startup: a storage read that fails must stop the node ──────────────────

fn entry_at(
    index: u64,
    term: u64,
) -> Entry {
    Entry {
        index,
        term,
        payload: None,
    }
}

/// Build `RaftLogCore` over a storage engine that reports `last_index` and answers the two
/// startup reads with the given results.
fn new_over(
    last_index: u64,
    entries: crate::Result<Vec<Entry>>,
    boundary: crate::Result<Option<LogId>>,
) -> crate::Result<std::sync::Arc<crate::RaftLogCore<crate::MockTypeConfig>>> {
    let mut mock = crate::MockStorageEngine::new();
    mock.expect_last_index().return_const(last_index);
    let mut entries = Some(entries);
    mock.expect_get_entries().returning(move |_| entries.take().expect("read once"));
    let mut boundary = Some(boundary);
    mock.expect_load_purge_boundary()
        .returning(move || boundary.take().expect("read once"));
    mock.expect_flush().returning(|| Ok(()));
    crate::RaftLogCore::<crate::MockTypeConfig>::new(1, std::sync::Arc::new(mock), None, 1000)
}

/// A log that cannot be read at startup stops the node.
///
/// Scenario: a follower acknowledged entries 1..=10 and restarts; reading them back fails with
/// an I/O error. Starting with an empty log would make the node deny entries it acknowledged,
/// which a leader counted toward a majority. Startup must fail instead.
#[tokio::test]
async fn test_new_fails_when_the_log_cannot_be_read() {
    let result = new_over(
        10,
        Err(crate::Error::Fatal("simulated read error".into())),
        Ok(None),
    );

    let err = result.expect_err("a log read error must fail startup");
    assert!(err.is_fatal(), "expected a fatal error, got {err:?}");
}

/// A storage engine that reports entries but returns none is inconsistent: startup fails.
///
/// Scenario: `last_index()` says the log ends at 10, yet reading 1..=10 returns nothing. One of
/// the two is wrong, and the node cannot tell which entries it holds.
#[tokio::test]
async fn test_new_fails_when_last_index_has_no_entries_behind_it() {
    let result = new_over(10, Ok(vec![]), Ok(None));

    let err = result.expect_err("last_index > 0 with no entries must fail startup");
    assert!(err.is_fatal(), "expected a fatal error, got {err:?}");
}

/// A purge boundary that cannot be read at startup stops the node.
///
/// Scenario: a node purged up to (5, 1) after a snapshot and restarts; reading the boundary
/// fails. Starting as if nothing was purged would make it forget the term of entry 5, and skip
/// the startup check that the state machine is not behind the purged log.
#[tokio::test]
async fn test_new_fails_when_the_purge_boundary_cannot_be_read() {
    let result = new_over(
        10,
        Ok((6..=10).map(|i| entry_at(i, 1)).collect()),
        Err(crate::Error::Fatal("simulated read error".into())),
    );

    let err = result.expect_err("a purge boundary read error must fail startup");
    assert!(err.is_fatal(), "expected a fatal error, got {err:?}");
}
