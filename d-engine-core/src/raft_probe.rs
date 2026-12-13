//! Test-only view of a node's commit index and role, read from outside the Raft loop.

use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

/// The commit index and role of one node, as of the end of its last Raft loop iteration.
///
/// The Raft loop is the only writer and publishes once per iteration. The two fields are
/// separate atomics, so a reader sees both from the same iteration only when it cannot run
/// between the two stores: on a single-threaded runtime, where the loop does not yield
/// inside [`RaftProbe::publish`]. Do not read it from another thread while the node runs.
#[derive(Debug, Default)]
pub struct RaftProbe {
    commit_index: AtomicU64,
    is_leader: AtomicBool,
}

impl RaftProbe {
    pub(crate) fn publish(
        &self,
        commit_index: u64,
        is_leader: bool,
    ) {
        self.commit_index.store(commit_index, Ordering::Relaxed);
        self.is_leader.store(is_leader, Ordering::Relaxed);
    }

    #[must_use]
    pub fn commit_index(&self) -> u64 {
        self.commit_index.load(Ordering::Relaxed)
    }

    #[must_use]
    pub fn is_leader(&self) -> bool {
        self.is_leader.load(Ordering::Relaxed)
    }
}
