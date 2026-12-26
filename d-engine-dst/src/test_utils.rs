//! Helpers shared by the check tests: build entries, logs, nodes and snapshots by hand.
//!
//! `node` gives a plain follower; the `NodeViewExt` methods change only the fields a test cares
//! about, for example `node(2, log(5, 1)).committed(5).leader()`.

use std::sync::Arc;

use d_engine_proto::common::Entry;

use crate::snapshot::{ClusterSnapshot, LogEntryView, NodeView};
use crate::storage::StoredEntry;

pub fn entry(
    index: u64,
    term: u64,
    payload_digest: u64,
) -> LogEntryView {
    LogEntryView {
        index,
        term,
        payload_digest,
    }
}

/// Entries 1..=`last` in `term`. The digest is derived from index and term, so two entries differ
/// in content whenever they differ in index or term.
pub fn log(
    last: u64,
    term: u64,
) -> Vec<LogEntryView> {
    (1..=last).map(|i| entry(i, term, i * 1000 + term)).collect()
}

/// `log` followed by `extra`. `extra` must continue the indexes of `log`.
pub fn log_then(
    mut log: Vec<LogEntryView>,
    extra: &[LogEntryView],
) -> Vec<LogEntryView> {
    log.extend_from_slice(extra);
    log
}

/// `entries` as the storage would hand them to a snapshot. The checks read only the views, so the
/// entries behind them are left empty.
fn stored(entries: Vec<LogEntryView>) -> Arc<Vec<StoredEntry>> {
    let stored = entries.into_iter().map(|view| StoredEntry {
        entry: Entry::default(),
        view,
    });
    Arc::new(stored.collect())
}

/// A follower holding `log`, all of it fsynced, in the term of its last entry, nothing committed
/// or applied.
pub fn node(
    node_id: u32,
    log: Vec<LogEntryView>,
) -> NodeView {
    NodeView {
        node_id,
        incarnation: 0,
        is_leader: false,
        current_term: log.last().map_or(0, |e| e.term),
        voted_for: None,
        durable_log: stored(log.clone()),
        log: stored(log),
        commit_index: 0,
        applied_index: 0,
        sm_digest: 0,
    }
}

pub fn snapshot(
    step: u64,
    nodes: Vec<NodeView>,
) -> ClusterSnapshot {
    ClusterSnapshot { step, nodes }
}

/// Changes one field of a `NodeView` built by `node`.
pub trait NodeViewExt {
    /// Everything up to `index` is committed.
    fn committed(
        self,
        index: u64,
    ) -> Self;
    /// The node announces itself leader of its current term.
    fn leader(self) -> Self;
    /// The node is in `term`, which may be later than the term of its last entry.
    fn term(
        self,
        term: u64,
    ) -> Self;
    /// Only `durable_log` is fsynced; `log` stays as it was.
    fn durable(
        self,
        durable_log: Vec<LogEntryView>,
    ) -> Self;
    /// The node has restarted `incarnation` times after a power loss.
    fn incarnation(
        self,
        incarnation: u32,
    ) -> Self;
    /// The node voted for `candidate` in its current term.
    fn voted(
        self,
        candidate: u32,
    ) -> Self;
    /// The node has applied up to `index`, and its state machine data then has digest `sm_digest`.
    fn applied(
        self,
        index: u64,
        sm_digest: u64,
    ) -> Self;
}

impl NodeViewExt for NodeView {
    fn committed(
        mut self,
        index: u64,
    ) -> Self {
        self.commit_index = index;
        self
    }

    fn leader(mut self) -> Self {
        self.is_leader = true;
        self
    }

    fn term(
        mut self,
        term: u64,
    ) -> Self {
        self.current_term = term;
        self
    }

    fn durable(
        mut self,
        durable_log: Vec<LogEntryView>,
    ) -> Self {
        self.durable_log = stored(durable_log);
        self
    }

    fn incarnation(
        mut self,
        incarnation: u32,
    ) -> Self {
        self.incarnation = incarnation;
        self
    }

    fn voted(
        mut self,
        candidate: u32,
    ) -> Self {
        self.voted_for = Some(candidate);
        self
    }

    fn applied(
        mut self,
        index: u64,
        sm_digest: u64,
    ) -> Self {
        self.applied_index = index;
        self.sm_digest = sm_digest;
        self
    }
}
