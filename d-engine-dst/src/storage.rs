//! An in-memory storage engine the harness owns: it can show what each node has written and
//! what would survive a power loss, and it can lose power.

use std::collections::BTreeMap;
use std::ops::RangeInclusive;
use std::sync::Arc;
use std::sync::Mutex;

use async_trait::async_trait;
use d_engine_core::HardState;
use d_engine_core::StorageEngine;
use d_engine_proto::common::Entry;
use d_engine_proto::common::LogId;

use crate::snapshot::LogEntryView;

/// One log entry and its view for the checks.
#[derive(Debug, PartialEq, Clone)]
pub struct StoredEntry {
    pub(crate) entry: Entry,
    /// What the checks read.
    pub view: LogEntryView,
}

/// The log and its purge boundary. `flush` copies both at once, so the disk never holds entries
/// removed by a purge without the boundary that replaces them.
#[derive(Debug, Clone, Default)]
struct LogInner {
    entries: Arc<Vec<StoredEntry>>,
    purged: Option<LogId>,
}

/// Everything behind one lock, so `flush` and `power_loss` never see half of an update.
#[derive(Debug, Default)]
struct State {
    /// What the node sees: every write so far.
    live: LogInner,
    /// What is on the disk: `live` as of the last `flush`.
    durable: LogInner,
    /// Durable as soon as `save_hard_state` returns, so there is only one copy.
    hard_state: Option<HardState>,
}

/// What [`MemStorageEngine::view`] returns.
#[derive(Debug, Clone)]
pub struct StorageView {
    /// As in [`MemStorageEngine::log`].
    pub log: Arc<Vec<StoredEntry>>,
    /// As in [`MemStorageEngine::durable_log`].
    pub durable_log: Arc<Vec<StoredEntry>>,
    /// The term and vote as saved; `None` before the first save.
    pub hard_state: Option<HardState>,
}

/// In-memory [`StorageEngine`] for simulation.
#[derive(Debug, Default)]
pub struct MemStorageEngine {
    state: Mutex<State>,
}

impl MemStorageEngine {
    /// An empty engine: a node that has never written anything.
    pub fn new() -> Self {
        Self::default()
    }

    /// The log as the node sees it, including entries not flushed yet.
    pub fn log(&self) -> BTreeMap<u64, Entry> {
        entries(&self.state.lock().unwrap().live)
    }

    /// The log a power loss would leave: what the last `flush` wrote.
    pub fn durable_log(&self) -> BTreeMap<u64, Entry> {
        entries(&self.state.lock().unwrap().durable)
    }

    /// The log, the durable log and the hard state, read under one lock so they describe the
    /// same moment: a flush between two separate reads would pair the log with a later disk.
    pub fn view(&self) -> StorageView {
        let state = self.state.lock().unwrap();
        StorageView {
            log: Arc::clone(&state.live.entries),
            durable_log: Arc::clone(&state.durable.entries),
            hard_state: state.hard_state,
        }
    }

    /// The engine a node finds after a power loss: `live` and `durable` are both this engine's
    /// `durable`, and the hard state is kept. This engine is left as it is; drop it.
    pub fn power_loss(&self) -> Self {
        let state = self.state.lock().unwrap();
        Self {
            state: Mutex::new(State {
                live: state.durable.clone(),
                durable: state.durable.clone(),
                hard_state: state.hard_state,
            }),
        }
    }
}

/// The position of the first entry whose index is `index` or higher.
fn position(
    log: &[StoredEntry],
    index: u64,
) -> usize {
    log.partition_point(|stored| stored.view.index < index)
}

/// The position just past the last entry whose index is `index` or lower.
fn position_after(
    log: &[StoredEntry],
    index: u64,
) -> usize {
    log.partition_point(|stored| stored.view.index <= index)
}

/// The entries of `log` without their views.
fn entries(log: &LogInner) -> BTreeMap<u64, Entry> {
    log.entries
        .iter()
        .map(|stored| (stored.view.index, stored.entry.clone()))
        .collect()
}

#[async_trait]
impl StorageEngine for MemStorageEngine {
    async fn persist_entries(
        &self,
        entries: Vec<Entry>,
    ) -> std::io::Result<()> {
        let mut state = self.state.lock().unwrap();
        let log = Arc::make_mut(&mut state.live.entries);
        for entry in entries {
            // The view, digest included, is built once here instead of at every step.
            let view = LogEntryView::from(&entry);
            let stored = StoredEntry { entry, view };
            match log.binary_search_by_key(&stored.view.index, |s| s.view.index) {
                Err(at)
                    if at == log.len()
                        && log
                            .last()
                            .is_none_or(|last| last.view.index + 1 == stored.view.index) =>
                {
                    log.push(stored)
                }
                _ => panic!(
                    "persist_entries must append right after the last entry, got index {}",
                    stored.view.index
                ),
            }
        }
        Ok(())
    }

    fn get_entries(
        &self,
        range: RangeInclusive<u64>,
    ) -> std::io::Result<Vec<Entry>> {
        assert!(
            range.start() <= range.end(),
            "get_entries got an empty range {range:?}"
        );
        let state = self.state.lock().unwrap();
        let log = &state.live.entries;
        let start = position(log, *range.start());
        let end = position_after(log, *range.end());
        Ok(log[start..end].iter().map(|stored| stored.entry.clone()).collect())
    }

    async fn purge(
        &self,
        cutoff_index: LogId,
    ) -> std::io::Result<()> {
        let mut state = self.state.lock().unwrap();
        state.live.purged = Some(cutoff_index);
        let log = Arc::make_mut(&mut state.live.entries);
        let end = position_after(log, cutoff_index.index);
        log.drain(..end);
        Ok(())
    }

    async fn truncate(
        &self,
        from_index: u64,
    ) -> std::io::Result<()> {
        let mut state = self.state.lock().unwrap();
        let log = Arc::make_mut(&mut state.live.entries);
        let at = position(log, from_index);
        log.truncate(at);
        Ok(())
    }

    fn save_hard_state(
        &self,
        hard_state: &HardState,
    ) -> std::io::Result<()> {
        self.state.lock().unwrap().hard_state = Some(*hard_state);
        Ok(())
    }

    fn load_hard_state(&self) -> std::io::Result<Option<HardState>> {
        Ok(self.state.lock().unwrap().hard_state)
    }

    fn flush(&self) -> std::io::Result<()> {
        let mut state = self.state.lock().unwrap();
        state.durable = LogInner {
            entries: Arc::new((*state.live.entries).clone()),
            purged: state.live.purged,
        };
        Ok(())
    }

    fn last_index(&self) -> u64 {
        self.state
            .lock()
            .unwrap()
            .live
            .entries
            .last()
            .map_or(0, |stored| stored.view.index)
    }

    fn load_purge_boundary(&self) -> std::io::Result<Option<LogId>> {
        Ok(self.state.lock().unwrap().live.purged)
    }
}
