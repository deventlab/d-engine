//! Check 1, Committed on quorum (P0-1).
//!
//! At every step, on every node, every entry at or below its commit index is already fsynced on a
//! majority of nodes. "Fsynced" means present in that node's `durable_log` with the same index,
//! term and payload digest.
//!
//! Raft paper, §5.3: "A log entry is committed once the leader that created the entry has
//! replicated it on a majority of the servers". Only entries from the leader's current term are
//! committed this way (§5.4.2): "If there exists an N such that N > commitIndex, a majority of
//! matchIndex[i] ≥ N, and log[N].term == currentTerm: set commitIndex = N" (Figure 2). A replica
//! counts only once it is on disk, because persistent state is "Updated on stable storage before
//! responding to RPCs" (Figure 2). That is why this check counts copies in `durable_log`, not in
//! `log`.

use crate::check::Check;
use crate::snapshot::ClusterSnapshot;

/// Needs no memory: each step is judged on its own snapshot.
#[derive(Default)]
pub struct CommittedOnQuorum;

impl Check for CommittedOnQuorum {
    fn name(&self) -> &'static str {
        "committed on quorum"
    }

    fn check(
        &mut self,
        snapshot: &ClusterSnapshot,
    ) -> Result<(), String> {
        let nodes = &snapshot.nodes;
        let quorum = nodes.len() / 2 + 1;
        for node in nodes {
            for entry in node.log.iter().filter(|e| e.index <= node.commit_index) {
                // `durable_log` is sorted by index, so look the entry up instead of scanning.
                let fsynced_on = nodes
                    .iter()
                    .filter(|n| {
                        n.durable_log
                            .binary_search_by_key(&entry.index, |e| e.index)
                            .is_ok_and(|i| n.durable_log[i] == *entry)
                    })
                    .count();
                if fsynced_on < quorum {
                    return Err(format!(
                        "step {}: node {} committed index {} (term {}), but it is fsynced on only {} of {} nodes (need {})",
                        snapshot.step,
                        node.node_id,
                        entry.index,
                        entry.term,
                        fsynced_on,
                        nodes.len(),
                        quorum
                    ));
                }
            }
        }

        Ok(())
    }
}
