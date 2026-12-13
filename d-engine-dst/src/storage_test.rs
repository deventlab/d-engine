use std::sync::Arc;
use std::sync::Mutex;

use async_trait::async_trait;
use d_engine_core::Error;
use d_engine_core::StorageEngine;
use d_engine_core::storage_engine_test::StorageEngineBuilder;
use d_engine_core::storage_engine_test::StorageEngineTestSuite;
use d_engine_proto::common::Entry;
use d_engine_proto::common::LogId;

use crate::storage::MemStorageEngine;

/// Runs the shared storage contract on the in-memory engine. A restart and a crash both go
/// through `power_loss`, so the suite checks that `power_loss` keeps exactly what was durable.
struct MemStorageEngineBuilder {
    /// The engine the last `build()` or `reopen()` returned: the "disk" a restart opens.
    last: Mutex<Option<Arc<MemStorageEngine>>>,
}

impl MemStorageEngineBuilder {
    fn new() -> Self {
        Self {
            last: Mutex::new(None),
        }
    }

    fn last(&self) -> Arc<MemStorageEngine> {
        Arc::clone(self.last.lock().unwrap().as_ref().expect("build() runs before reopen()"))
    }

    fn remember(
        &self,
        engine: MemStorageEngine,
    ) -> Arc<MemStorageEngine> {
        let engine = Arc::new(engine);
        *self.last.lock().unwrap() = Some(Arc::clone(&engine));
        engine
    }
}

#[async_trait]
impl StorageEngineBuilder for MemStorageEngineBuilder {
    type Engine = MemStorageEngine;

    async fn build(&self) -> Result<Arc<Self::Engine>, Error> {
        Ok(self.remember(MemStorageEngine::new()))
    }

    /// A clean restart: the process closed, writing out what it held, then started again.
    async fn reopen(&self) -> Result<Arc<Self::Engine>, Error> {
        let old = self.last();
        old.flush()?;
        Ok(self.remember(old.power_loss()))
    }

    /// A crash: only what the last `flush` wrote is found.
    async fn build_from_crash_image(&self) -> Result<Option<Arc<Self::Engine>>, Error> {
        Ok(Some(Arc::new(self.last().power_loss())))
    }

    async fn cleanup(&self) -> Result<(), Error> {
        Ok(())
    }
}

#[tokio::test]
async fn test_mem_storage_engine_meets_the_storage_contract() -> Result<(), Error> {
    StorageEngineTestSuite::run_all_tests(MemStorageEngineBuilder::new()).await
}

fn entries(range: std::ops::RangeInclusive<u64>) -> Vec<Entry> {
    range
        .map(|index| Entry {
            index,
            term: 1,
            payload: None,
        })
        .collect()
}

/// A power loss drops every write since the last `flush`: new entries and a purge alike. The
/// contract suite only checks what survives; if `power_loss` kept unflushed writes, it would
/// still pass, and no simulated power loss could ever catch a reply sent before the fsync.
#[tokio::test]
async fn test_power_loss_drops_writes_since_the_last_flush() -> Result<(), Error> {
    let engine = MemStorageEngine::new();
    engine.persist_entries(entries(1..=5)).await?;
    engine.flush()?;
    engine.persist_entries(entries(6..=8)).await?;
    engine.purge(LogId { term: 1, index: 3 }).await?;

    assert_eq!(
        engine.log().keys().copied().collect::<Vec<_>>(),
        vec![4, 5, 6, 7, 8]
    );
    assert_eq!(
        engine.durable_log().keys().copied().collect::<Vec<_>>(),
        vec![1, 2, 3, 4, 5]
    );

    let restarted = engine.power_loss();
    assert_eq!(
        restarted.log().keys().copied().collect::<Vec<_>>(),
        vec![1, 2, 3, 4, 5],
        "entries 6..=8 and the purge were never flushed"
    );
    assert_eq!(restarted.last_index(), 5);
    assert_eq!(
        restarted.load_purge_boundary()?,
        None,
        "the purge was never flushed"
    );
    Ok(())
}

/// A truncate is not durable until `flush` either: after a power loss the removed tail is back.
/// A node that loses power between removing its conflicting entries and writing the leader's
/// must restart with its old tail, not with a shorter log it never flushed.
#[tokio::test]
async fn test_power_loss_brings_back_a_tail_truncated_since_the_last_flush() -> Result<(), Error> {
    let engine = MemStorageEngine::new();
    engine.persist_entries(entries(1..=8)).await?;
    engine.flush()?;
    engine.truncate(6).await?;
    assert_eq!(engine.last_index(), 5);

    let restarted = engine.power_loss();
    assert_eq!(
        restarted.last_index(),
        8,
        "the truncate was never flushed, so entries 6..=8 are still on the disk"
    );
    Ok(())
}

/// The engine after a power loss is itself a node with a disk: what it holds survives the next
/// power loss without a new `flush`, and writes after the restart follow the same rule.
#[tokio::test]
async fn test_power_loss_twice_keeps_what_was_flushed_before_the_first() -> Result<(), Error> {
    let engine = MemStorageEngine::new();
    engine.persist_entries(entries(1..=5)).await?;
    engine.flush()?;

    let once = engine.power_loss();
    once.persist_entries(entries(6..=7)).await?;
    let twice = once.power_loss();

    assert_eq!(
        twice.log().keys().copied().collect::<Vec<_>>(),
        vec![1, 2, 3, 4, 5],
        "1..=5 were flushed before the first power loss; 6..=7 never were"
    );
    Ok(())
}
