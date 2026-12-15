//! An in-memory storage engine the harness owns: it can show what each node has written and
//! what would survive a power loss, and it can lose power.

use std::collections::BTreeMap;
use std::ops::RangeInclusive;
use std::sync::Mutex;

use async_trait::async_trait;
use d_engine_core::HardState;
use d_engine_core::StorageEngine;
use d_engine_proto::common::Entry;
use d_engine_proto::common::LogId;

/// The log and its purge boundary. `flush` copies both at once, so the disk never holds entries
/// removed by a purge without the boundary that replaces them.
#[derive(Debug, Clone, Default)]
struct LogInner {
    entries: BTreeMap<u64, Entry>,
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
    pub log: BTreeMap<u64, Entry>,
    /// As in [`MemStorageEngine::durable_log`].
    pub durable_log: BTreeMap<u64, Entry>,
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
        self.state.lock().unwrap().live.entries.clone()
    }

    /// The log a power loss would leave: what the last `flush` wrote.
    pub fn durable_log(&self) -> BTreeMap<u64, Entry> {
        self.state.lock().unwrap().durable.entries.clone()
    }

    /// The log, the durable log and the hard state, read under one lock so they describe the
    /// same moment: a flush between two separate reads would pair the log with a later disk.
    pub fn view(&self) -> StorageView {
        let state = self.state.lock().unwrap();
        StorageView {
            log: state.live.entries.clone(),
            durable_log: state.durable.entries.clone(),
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

#[async_trait]
impl StorageEngine for MemStorageEngine {
    async fn persist_entries(
        &self,
        entries: Vec<Entry>,
    ) -> std::io::Result<()> {
        let mut state = self.state.lock().unwrap();
        state.live.entries.extend(entries.into_iter().map(|e| (e.index, e)));
        Ok(())
    }

    fn get_entries(
        &self,
        range: RangeInclusive<u64>,
    ) -> std::io::Result<Vec<Entry>> {
        let state = self.state.lock().unwrap();
        Ok(state.live.entries.range(range).map(|(_, e)| e.clone()).collect())
    }

    async fn purge(
        &self,
        cutoff_index: LogId,
    ) -> std::io::Result<()> {
        let mut state = self.state.lock().unwrap();
        state.live.purged = Some(cutoff_index);
        state.live.entries.retain(|key, _| key > &cutoff_index.index);
        Ok(())
    }

    async fn truncate(
        &self,
        from_index: u64,
    ) -> std::io::Result<()> {
        let mut state = self.state.lock().unwrap();
        state.live.entries.retain(|key, _| key < &from_index);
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
        state.durable = state.live.clone();
        Ok(())
    }

    fn last_index(&self) -> u64 {
        self.state
            .lock()
            .unwrap()
            .live
            .entries
            .last_key_value()
            .map_or(0, |(index, _)| *index)
    }

    fn load_purge_boundary(&self) -> std::io::Result<Option<LogId>> {
        Ok(self.state.lock().unwrap().live.purged)
    }
}
