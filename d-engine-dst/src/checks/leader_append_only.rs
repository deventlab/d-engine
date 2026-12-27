//! Check 10, Leader append-only (P1-7).
//!
//! Raft paper, Figure 3: "Leader Append-Only: a leader never overwrites or deletes entries in its
//! log; it only appends new entries". §5.4.3: "leaders never remove entries, and followers only
//! remove entries if they conflict with the leader".
//!
//! Example: node 1 leads term 5 with entries 1 to 10. A new write must become entry 11; node 1
//! must not overwrite entry 8, and must not drop entry 10. This protects uncommitted entries too,
//! which check 2 does not: a leader that rewrites its own uncommitted entry 8 sends followers two
//! different entries with the same index and term, and log matching (check 3) breaks.
//!
//! So, while a node leads a term, every entry it held at the previous step must still be in its
//! log at the next step, at the same index, with the same term and the same content. New entries
//! at the end are fine. Compare `log` (what the engine holds now), not `durable_log`.
//!
//! The rule holds per (node, term). Once a node stops leading, its log may be cut back by the next
//! leader: that is legal. If it later leads a new term, it starts again from the log it holds
//! then. Followers are never compared.
//!
//! Term going backwards is not checked here: check 6 (monotonic term and vote) checks it for
//! every node at every step, leaders included.

// TODO(owner): implement. Points to decide while writing it:
// - What to remember: for each (node, term) it has led, the log it held the last time it was seen
//   leading that term. Choose a map type whose iteration order does not depend on a random hasher
//   if you ever iterate it.
// - Update the memory at every step it leads, not only the first time (compare with the previous
//   step, as in checks 6, 8 and 9).
// - "Still there unchanged" means: the remembered log is a prefix of the current log. Compare
//   whole entries (index, term, digest), and treat a shorter log as a violation too.
// - Error message: name the step, the node, the term, and the first index that changed or
//   disappeared, with the old and new (term, digest).

use std::collections::BTreeMap;

use crate::check::Check;
use crate::snapshot::{ClusterSnapshot, LogEntryView};

/// Remembers, for each (node, term) it has led, the log it held the last time it led that term.
#[derive(Default)]
pub struct LeaderAppendOnly {
    // (node id, term) -> the log it held the last time it was seen leading that term
    leader_local_logs: BTreeMap<(u32, u64), Vec<LogEntryView>>,
}

impl Check for LeaderAppendOnly {
    fn name(&self) -> &'static str {
        "leader append-only"
    }

    fn check(
        &mut self,
        snapshot: &ClusterSnapshot,
    ) -> Result<(), String> {
        for node in snapshot.nodes.iter().filter(|n| n.is_leader) {
            if let Some(last_local_logs) =
                self.leader_local_logs.get(&(node.node_id, node.current_term))
                && (node.log.len() < last_local_logs.len()
                    || !last_local_logs.iter().eq(node.log_views().take(last_local_logs.len())))
            {
                // First index where the old log and the new log disagree. If every common entry
                // matches, the new log is shorter and the first missing index is where it ends.
                let at = last_local_logs
                    .iter()
                    .zip(node.log_views())
                    .position(|(old, new)| old != new)
                    .unwrap_or(node.log.len());
                let old = &last_local_logs[at];
                let now = match node.log_view_at(old.index) {
                    Some(new) => format!("(term {}, digest {})", new.term, new.payload_digest),
                    None => "gone".to_string(),
                };
                return Err(format!(
                    "step {}: node {} leading term {} changed entry {}: was (term {}, digest {}), now {}",
                    snapshot.step,
                    node.node_id,
                    node.current_term,
                    old.index,
                    old.term,
                    old.payload_digest,
                    now
                ));
            }

            self.leader_local_logs.insert(
                (node.node_id, node.current_term),
                node.log_views().cloned().collect(),
            );
        }

        Ok(())
    }
}
