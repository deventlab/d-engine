//! Check 3, Log matching (P0-3).
//!
//! For any two nodes, if both hold an entry at the same index with the same term, then their logs
//! are identical, term and payload digest, from index 1 up to and including that index.
//!
//! Raft paper, Figure 3: "Log Matching: if two logs contain an entry with the same index and term,
//! then the logs are identical in all entries up through the given index". §5.3 splits it in two:
//!
//! 1. "If two entries in different logs have the same index and term, then they store the same
//!    command", because "a leader creates at most one entry with a given log index in a given
//!    term". `same_term_other_content_fails` breaks this half.
//! 2. "If two entries in different logs have the same index and term, then the logs are identical
//!    in all preceding entries", kept by the AppendEntries consistency check: a follower rejects
//!    new entries unless it holds an entry at `prevLogIndex` whose term matches `prevLogTerm`
//!    (Figure 2, AppendEntries step 2). `earlier_entry_differs_fails` breaks this half.
//!
//! It is enough to compare up to the highest index where the two logs agree on the term: the
//! prefix up to any lower agreeing index is part of that comparison. Past that index the logs may
//! differ: those are uncommitted entries a new leader will overwrite (Figure 7, followers c to f).

use crate::check::Check;
use crate::snapshot::ClusterSnapshot;

/// Needs no memory: each step is judged on its own snapshot.
#[derive(Default)]
pub struct LogMatching;

impl Check for LogMatching {
    fn name(&self) -> &'static str {
        "log matching"
    }

    fn check(
        &mut self,
        snapshot: &ClusterSnapshot,
    ) -> Result<(), String> {
        // Every pair of nodes, each pair once.
        for i in 0..snapshot.nodes.len() {
            for j in (i + 1)..snapshot.nodes.len() {
                let a = &snapshot.nodes[i];
                let b = &snapshot.nodes[j];
                // Both logs start at index 1 while snapshots are out of scope, so `zip` pairs
                // entries at the same index. Pass 1: the highest index where the terms agree.
                let mut last = None;

                for (x, y) in a.log_views().zip(b.log_views()) {
                    if x.term == y.term {
                        last = Some(x.index);
                    }
                }

                // Pass 2: entries 1..=l must be identical. Index `l` is the `l`-th entry.
                if let Some(l) = last {
                    let len = l as usize;
                    for (x, y) in a.log_views().take(len).zip(b.log_views().take(len)) {
                        if x != y {
                            return Err(format!(
                                "step {}: nodes {} and {} agree on the term at index {}, but differ at index {}: (term {}, digest {}) vs (term {}, digest {})",
                                snapshot.step,
                                a.node_id,
                                b.node_id,
                                l,
                                x.index,
                                x.term,
                                x.payload_digest,
                                y.term,
                                y.payload_digest
                            ));
                        }
                    }
                }
            }
        }

        Ok(())
    }
}
