//! Tests that read the engine's own RocksDB write-ahead log, to check how many separate writes an
//! operation makes. A child module of the engine, so it can reach the private `db`.

use d_engine_core::StorageEngine;
use d_engine_proto::common::Entry;
use d_engine_proto::common::LogId;

use super::RocksDBStorageEngine;

/// Number of write batches recorded in the WAL after sequence number `after`
/// (`get_updates_since(n)` yields the batches that come after `n`).
fn batches_since(
    engine: &RocksDBStorageEngine,
    after: u64,
) -> usize {
    engine
        .db
        .get_updates_since(after)
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap()
        .len()
}

/// `purge` removes the entries and stores the boundary in one atomic write.
///
/// The boundary holds the term of the last purged entry. Two separate writes leave a crash window
/// in which the entries are gone and the boundary is not stored yet: after a restart the node no
/// longer knows that term. One write batch is all or nothing, so there is no such window.
#[tokio::test]
async fn test_purge_is_one_atomic_write() {
    let dir = tempfile::tempdir().unwrap();
    let engine = RocksDBStorageEngine::new(dir.path()).unwrap();
    engine
        .persist_entries(
            (1..=10)
                .map(|i| Entry {
                    index: i,
                    term: 1,
                    payload: None,
                })
                .collect(),
        )
        .await
        .unwrap();
    engine.flush().unwrap();

    let before = engine.db.latest_sequence_number();
    engine.purge(LogId { index: 5, term: 1 }).await.unwrap();
    // The WAL is flushed by hand (`manual_wal_flush`): write it out so the iterator sees it.
    engine.flush().unwrap();

    assert_eq!(
        batches_since(&engine, before),
        1,
        "purge must remove the entries and store the boundary in a single write batch"
    );
}
