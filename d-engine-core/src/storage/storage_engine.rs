//! Storage engine trait for Raft consensus.
//!
//! See the [server customization guide](https://github.com/deventlab/d-engine/blob/master/d-engine/src/docs/server_guide/customize-storage-engine.md) for details.

use std::ops::RangeInclusive;

use async_trait::async_trait;
use d_engine_proto::common::Entry;
use d_engine_proto::common::LogId;
#[cfg(any(test, feature = "__test_support"))]
use mockall::automock;

use crate::HardState;

/// High-performance storage abstraction for Raft consensus
///
/// Design principles:
/// - Zero-cost abstractions through static dispatch
/// - Async-ready for I/O parallelism
/// - Minimal interface for maximum performance
///
/// Every method except `last_index()` returns `std::io::Result`. Wrap your storage library's
/// error with `io::Error::other`. The engine treats every error as fatal and stops the node.
#[cfg_attr(any(test, feature = "__test_support"), automock)]
#[async_trait]
pub trait StorageEngine: Send + Sync + 'static {
    /// Append entries to the log.
    ///
    /// `entries` are contiguous and start at `last_index() + 1`; after a `truncate(i)` they
    /// start at `i`; after every entry was purged, right after the purge boundary. They need not be durable when this returns: `flush()` makes them durable,
    /// and may run on another thread at the same time as this call.
    async fn persist_entries(
        &self,
        entries: Vec<Entry>,
    ) -> std::io::Result<()>;

    /// Get entries in range [start, end] (inclusive)
    ///
    /// # Performance
    /// Should use efficient range scans. Expected latency: <1ms for 10k entries.
    fn get_entries(
        &self,
        range: RangeInclusive<u64>,
    ) -> std::io::Result<Vec<Entry>>;

    /// Remove every entry with index `<= cutoff.index`, and store `cutoff` as the purge boundary
    /// that `load_purge_boundary()` returns.
    ///
    /// `cutoff` is never below the boundary of an earlier call: the engine owns that rule and
    /// fails before calling, so an implementation stores `cutoff` without comparing.
    ///
    /// The engine purges only entries already covered by a snapshot. A crash midway may leave
    /// the removed entries in place, but must never lose the boundary while the entries are gone:
    /// write both in one atomic batch, or the boundary first. Durable after the next `flush()`.
    async fn purge(
        &self,
        cutoff_index: LogId,
    ) -> std::io::Result<()>;

    /// Delete every entry with index `>= from_index`. The engine calls it when a leader's entries
    /// conflict with this node's tail, then writes the leader's entries with `persist_entries`.
    ///
    /// # Contract
    /// - If `from_index` is past the last entry, nothing is removed and `last_index()` does not
    ///   change.
    /// - It need not be atomic, but it must never leave a hole: remove entries from the tail
    ///   backward, so a crash midway leaves a shorter, contiguous log.
    /// - It need not be durable when it returns: the next `flush()` makes it durable.
    async fn truncate(
        &self,
        from_index: u64,
    ) -> std::io::Result<()>;

    /// Persist the hard state (current term and votedFor).
    ///
    /// The write must be durable when this returns: the node answers a vote right after it, and
    /// no `flush()` follows. A vote lost in a crash lets the node vote twice in one term.
    fn save_hard_state(
        &self,
        state: &HardState,
    ) -> std::io::Result<()>;

    /// Load the persisted hard state, or `None` on a node that has never saved one.
    fn load_hard_state(&self) -> std::io::Result<Option<HardState>>;

    /// Make every log entry written so far durable.
    ///
    /// The engine calls it before it answers an RPC that depends on what was written. A store
    /// whose writes are already durable when they return still implements it, as `Ok(())`.
    fn flush(&self) -> std::io::Result<()>;

    /// Index of the last entry stored, or 0 when none is: an empty log, or every entry purged.
    ///
    /// The engine reads it once, when the node starts. It must give the same answer while the
    /// store is running as after a restart.
    fn last_index(&self) -> u64;

    /// Load the purge boundary persisted by the last `purge()` call.
    ///
    /// Returns the `LogId` (index + term) of the highest entry ever purged,
    /// or `None` if `purge()` has never been called. `RaftLogCore::new()`
    /// uses this to restore `last_purged_index/term` after a restart so that
    /// `entry_term(last_purged_index)` returns the correct term even though
    /// the entry has been removed from the in-memory log.
    fn load_purge_boundary(&self) -> std::io::Result<Option<LogId>>;
}
