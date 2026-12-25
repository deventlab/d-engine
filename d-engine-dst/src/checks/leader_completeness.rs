//! Check 4, Leader completeness (P0-4).
//!
//! Raft paper, Figure 3: "Leader Completeness: if a log entry is committed in a given term, then
//! that entry will be present in the logs of the leaders for all higher-numbered terms". §5.4
//! states the goal of the election restriction as: "the leader for any given term contains all of
//! the entries committed in previous terms". The proof in §5.4.3 ends with: "the leaders of all
//! terms greater than T must contain all entries from term T that are committed in term T", and
//! "The Log Matching Property guarantees that future leaders will also contain entries that are
//! committed indirectly, such as index 2 in Figure 8(d)".
//!
//! Kept by the election restriction (§5.4.1): "Raft uses the voting process to prevent a candidate
//! from winning an election unless its log contains all committed entries", and "the voter denies
//! its vote if its own log is more up-to-date than that of the candidate". RequestVote carries
//! the candidate's `lastLogIndex` and `lastLogTerm`, and "up-to-date" is defined as: "If the logs
//! have last entries with different terms, then the log with the later term is more up-to-date.
//! If the logs end with the same term, then whichever log is longer is more up-to-date".
//!
//! Note "higher-numbered terms": a leader of an older term, cut off from the cluster and still
//! believing it leads, is not required to hold entries committed after its term.

use std::collections::{BTreeMap, HashMap};

use crate::check::Check;
use crate::snapshot::{ClusterSnapshot, LogEntryView};

/// Remembers every entry ever seen committed, because a restart lowers a node's commit index (to
/// its last applied index).
#[derive(Default)]
pub struct LeaderCompleteness {
    /// Every entry we have ever seen committed. Kept across restarts, because a restart
    /// lowers a node's commit_index (to its last applied index) and the snapshot alone would
    /// forget it.
    ///
    /// Maps: index -> (commit term, entry).
    ///
    /// "Commit term" is the term in which the entry became committed. It may be later than
    /// the entry's own term (Figure 8), and the snapshot does not record it, so we estimate it:
    ///   1. Every node that knows the entry is committed has current_term >= commit term.
    ///      (Terms never go down, and the node learned of the commit after it happened.)
    ///   2. So the smallest current_term among those nodes is the best estimate.
    ///   3. We re-estimate when a node newly learns the entry is committed, and keep the smallest.
    ///
    /// The estimate can be too high, but never too low. Too high is safe: a leader must hold
    /// the entry only if leader.term > commit term, so a higher estimate just checks fewer
    /// leaders (we may miss a bug, but never raise a false alarm).
    committed_entries: BTreeMap<u64, (u64, LogEntryView)>,
    /// Node id -> the commit index up to which this check has recorded entries.
    last_commit: HashMap<u32, u64>,
}

impl Check for LeaderCompleteness {
    fn name(&self) -> &'static str {
        "leader completeness"
    }

    fn check(
        &mut self,
        snapshot: &ClusterSnapshot,
    ) -> Result<(), String> {
        for node in &snapshot.nodes {
            let last_commit = *self.last_commit.get(&node.node_id).unwrap_or(&0);
            for entry in node
                .log
                .iter()
                .filter(|e| last_commit < e.index && e.index <= node.commit_index)
            {
                let min_term = snapshot
                    .nodes
                    .iter()
                    // Nodes that know the entry is committed.
                    .filter(|n| n.commit_index >= entry.index)
                    // Each is at or past the commit term.
                    .map(|n| n.current_term)
                    // The lowest is the closest estimate.
                    .min()
                    .expect("the node being read has committed this entry");
                self.committed_entries
                    .entry(entry.index)
                    .and_modify(|e| e.0 = e.0.min(min_term))
                    .or_insert_with(|| (min_term, entry.clone()));
            }
            self.last_commit.insert(node.node_id, node.commit_index);
        }

        // Check every leader: a stale leader cut off by a partition may still claim to lead. Only
        // leaders of terms after the commit term must hold the entry.
        for leader in snapshot.nodes.iter().filter(|n| n.is_leader) {
            for (k, (t, v)) in &self.committed_entries {
                if leader.current_term > *t
                    && !leader
                        .log
                        .binary_search_by_key(&v.index, |e| e.index)
                        .is_ok_and(|i| leader.log[i] == *v)
                {
                    return Err(format!(
                        "step {}: node {} leads term {}, but does not hold index {} as (term {}, digest {}), committed in term {}",
                        snapshot.step,
                        leader.node_id,
                        leader.current_term,
                        k,
                        v.term,
                        v.payload_digest,
                        t
                    ));
                }
            }
        }

        Ok(())
    }
}
