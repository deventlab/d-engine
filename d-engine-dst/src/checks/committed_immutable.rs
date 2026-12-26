//! Check 2, Committed entries never change (P0-2).
//!
//! The term and payload digest at an index are recorded the first time any node holds that index
//! at or below its commit index. Afterwards, no node may hold a different term or digest at that
//! index at or below its own commit index.
//!
//! Raft paper, §5.3: "Raft guarantees that committed entries are durable and will eventually be
//! executed by all of the available state machines". A follower deletes an entry only when it
//! conflicts with the leader (Figure 2, AppendEntries step 3: "If an existing entry conflicts with
//! a new one (same index but different terms), delete the existing entry and all that follow
//! it"), and every new leader holds every committed entry (Leader Completeness, §5.4). In the
//! words of §5.4.3: "leaders never remove entries, and followers only remove entries if they
//! conflict with the leader".
//!
//! Above a node's own commit index a different entry is legal. Figure 8(e): S5 still holds its
//! entry from term 3 at index 2, while the entry from term 2 at that index is committed: S1
//! replicated an entry from its current term on a majority, which "commits all preceding entries"
//! with it. `stale_uncommitted_copy_passes` is that state.
//!
//! Not holding the index at all is also allowed: a lagging follower has not received it yet.
//! Comparing the term alone would miss an entry whose content was replaced under the same term.

use std::collections::HashMap;

use crate::check::{Check, FULL_CHECK_EVERY};
use crate::snapshot::{ClusterSnapshot, LogEntryView};

/// Needs memory: what each index looked like when it was first committed.
#[derive(Default)]
pub struct CommittedImmutable {
    /// Index -> the entry as it was first seen committed.
    committed_entries: HashMap<u64, LogEntryView>,
    /// Node id -> the commit index up to which this check has recorded entries.
    last_commit: HashMap<u32, u64>,
}

impl Check for CommittedImmutable {
    fn name(&self) -> &'static str {
        "committed entries never change"
    }

    fn check(
        &mut self,
        snapshot: &ClusterSnapshot,
    ) -> Result<(), String> {
        // Pass 1: record newly committed indexes from every node before comparing anything, so
        // the order of nodes in the snapshot does not matter.
        for node in &snapshot.nodes {
            let last_commit = *self.last_commit.get(&node.node_id).unwrap_or(&0);
            for entry in node
                .log
                .iter()
                .filter(|e| last_commit < e.index && e.index <= node.commit_index)
            {
                self.committed_entries.entry(entry.index).or_insert_with(|| entry.clone());
            }
        }

        // Pass 2: compare each node's newly committed entries, or all of them every
        // `FULL_CHECK_EVERY` steps. Above its commit index, a stale entry from a crashed
        // leader is legal.
        let full = snapshot.step % FULL_CHECK_EVERY == 0;

        for node in &snapshot.nodes {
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
                if let Some(committed) = self.committed_entries.get(&entry.index)
                    && committed != entry
                {
                    return Err(format!(
                        "step {}: node {} holds index {} as (term {}, digest {}), but it was committed as (term {}, digest {})",
                        snapshot.step,
                        node.node_id,
                        entry.index,
                        entry.term,
                        entry.payload_digest,
                        committed.term,
                        committed.payload_digest
                    ));
                }
            }
        }
        for node in &snapshot.nodes {
            self.last_commit.insert(node.node_id, node.commit_index);
        }

        Ok(())
    }
}
