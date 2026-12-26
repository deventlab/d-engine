//! Check 1, Committed on quorum (P0-1).
//!
//! After every step, checks that each entry a node has committed is in the `durable_log` of a
//! majority of nodes, with the same index, term and payload digest. Otherwise a power loss on
//! that majority could lose a write the client was told succeeded.
//!
//! Raft paper, §5.3: "A log entry is committed once the leader that created the entry has
//! replicated it on a majority of the servers". Only entries from the leader's current term are
//! committed this way (§5.4.2): "If there exists an N such that N > commitIndex, a majority of
//! matchIndex[i] ≥ N, and log[N].term == currentTerm: set commitIndex = N" (Figure 2). A replica
//! counts only once it is on disk, because persistent state is "Updated on stable storage before
//! responding to RPCs" (Figure 2). That is why this check counts copies in `durable_log`, not in
//! `log`.

use std::collections::HashMap;

use crate::check::{Check, FULL_CHECK_EVERY};
use crate::snapshot::ClusterSnapshot;

/// Checks only newly committed entries, plus all of them every `FULL_CHECK_EVERY` steps.
#[derive(Default)]
pub struct CommittedOnQuorum {
    /// Node id -> the commit index up to which this check has checked entries.
    last_commit: HashMap<u32, u64>,
}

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
        let full = snapshot.step % FULL_CHECK_EVERY == 0;
        for node in nodes {
            let last_commit = if full {
                0
            } else {
                *self.last_commit.get(&node.node_id).unwrap_or(&0)
            };
            for entry in node
                .log
                .iter()
                .filter(|e| last_commit < e.index && e.index <= node.commit_index)
            {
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
            self.last_commit.insert(node.node_id, node.commit_index);
        }

        Ok(())
    }
}
