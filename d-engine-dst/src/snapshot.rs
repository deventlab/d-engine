//! What the checkers see: the state of every node, taken between two steps.
//!
//! A field is here only because some check reads it. Each field names the checks that use it.
//! The harness fills the snapshot from what it can observe directly (the in-memory storage and
//! state machine it owns, and the probe), never from d-engine's own view of other nodes: a
//! leader's match index, for example, is not here, because checking a bug with the value the bug
//! produced proves nothing.

use std::hash::Hash;
use std::hash::Hasher;
use std::sync::Arc;

use d_engine_proto::common::Entry;

use crate::storage::StoredEntry;

/// The whole cluster at one moment between two steps.
#[derive(Clone, Debug, PartialEq)]
pub struct ClusterSnapshot {
    /// Step number in this run, for error messages.
    pub step: u64,
    /// One view per node, sorted by `node_id` so the order is the same in every run.
    pub nodes: Vec<NodeView>,
}

/// One node as the checkers see it.
#[derive(Clone, Debug, PartialEq)]
pub struct NodeView {
    pub node_id: u32,
    /// Starts at 0 and goes up by one each time the node restarts after a power loss.
    /// Checks 8 and 9 use it to tell "went backwards while running" from "restarted".
    pub incarnation: u32,
    /// The node announces itself leader of `current_term`. Checks 4, 5 and 10.
    pub is_leader: bool,
    /// Check 6.
    pub current_term: u64,
    /// The node this node voted for in `current_term`, if any. Check 6.
    pub voted_for: Option<u32>,
    /// The node's log as the engine sees it now, including writes not yet fsynced, keyed by
    /// index. Shared with the storage, not copied. Checks 2, 3, 4, 10 and 11.
    pub log: Arc<Vec<StoredEntry>>,
    /// The log that would survive a power loss right now: only what the storage has fsynced.
    /// It can differ from `log` in content, not only in length, because a truncate is not durable
    /// until the next fsync. Check 1.
    pub durable_log: Arc<Vec<StoredEntry>>,
    /// Highest index this node knows is committed. Read by checks 1, 2, 4, 9 and 11.
    pub commit_index: u64,
    /// Highest index this node's state machine has applied. Read by checks 7, 8 and 11.
    pub applied_index: u64,
    /// Digest of the state machine data. Checks 7 and 8.
    pub sm_digest: u64,
}

impl NodeView {
    /// The log's entries as the checks see them, in index order.
    pub fn log_views(&self) -> impl Iterator<Item = &LogEntryView> {
        self.log.iter().map(|stored| &stored.view)
    }
    /// The entries with index in `(after, up_to]`, in index order.
    pub fn log_views_between(
        &self,
        after: u64,
        up_to: u64,
    ) -> impl Iterator<Item = &LogEntryView> {
        let start = self.log.partition_point(|stored| stored.view.index <= after);
        self.log[start..]
            .iter()
            .take_while(move |stored| stored.view.index <= up_to)
            .map(|stored| &stored.view)
    }
    /// The entry at `index` in `log`, if the node holds it.
    pub fn log_view_at(
        &self,
        index: u64,
    ) -> Option<&LogEntryView> {
        view_at(&self.log, index)
    }

    /// The entry at `index` in `durable_log`, if it is fsynced.
    pub fn durable_view_at(
        &self,
        index: u64,
    ) -> Option<&LogEntryView> {
        view_at(&self.durable_log, index)
    }
}

/// The entry at `index` in a log sorted by index.
fn view_at(
    log: &[StoredEntry],
    index: u64,
) -> Option<&LogEntryView> {
    let at = log.binary_search_by_key(&index, |stored| stored.view.index).ok()?;
    Some(&log[at].view)
}

/// One log entry.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LogEntryView {
    pub index: u64,
    pub term: u64,
    /// Digest of the raft log payload
    pub payload_digest: u64,
}

impl From<&Entry> for LogEntryView {
    /// The digest hashes the payload's `Debug` form: it shows every field, and this crate does not
    /// depend on the encoder the engine uses for the payload.
    fn from(entry: &Entry) -> Self {
        let mut hasher = std::hash::DefaultHasher::new();
        format!("{:?}", entry.payload).hash(&mut hasher);
        Self {
            index: entry.index,
            term: entry.term,
            payload_digest: hasher.finish(),
        }
    }
}
