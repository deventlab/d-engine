//! Check 9, Commit never goes backwards while running (P1-5).
//!
//! P1-5: within one run, a node's commit index does not go back. Raft paper, Figure 2:
//! `commitIndex` is volatile state ("index of highest log entry known to be committed (initialized
//! to 0, increases monotonically)"). A node that forgets a commit while running could, for
//! example, answer a read as if a committed write had not happened.
//!
//! So compare each node with the last snapshot in which it was seen:
//! - Same `incarnation` (no restart in between): `commit_index` must not go down.
//! - `incarnation` went up (it restarted): any `commit_index` is allowed. The commit index is not
//!   saved; a restarted node starts again from its last applied index, which may be lower. From
//!   then on, the new value is the one to compare with.
//!
//! P1-5 also asks that after a restart the commit index is at least the applied index. That is not
//! checked here: check 11 checks `applied <= commit` at every step, the step after a restart
//! included.
//!
//! The memory survives restarts and absences: a node missing from some snapshots is compared with
//! the last time it was seen. Each node is compared only with its own past, never with other nodes.

use std::collections::BTreeMap;

use crate::check::Check;
use crate::snapshot::ClusterSnapshot;

/// Remembers, per node and across restarts, the incarnation and commit index seen last time.
#[derive(Default)]
pub struct MonotonicCommit {
    // Node id -> (commit index, incarnation) seen last time
    last_seen: BTreeMap<u32, (u64, u32)>,
}

impl Check for MonotonicCommit {
    fn name(&self) -> &'static str {
        "commit never goes backwards while running"
    }

    fn check(
        &mut self,
        snapshot: &ClusterSnapshot,
    ) -> Result<(), String> {
        for node in &snapshot.nodes {
            if let Some((commit_index, incarnation)) = self.last_seen.get(&node.node_id)
                && *incarnation == node.incarnation
                && node.commit_index < *commit_index
            {
                return Err(format!(
                    "step {}: node {} went from committed {} back to {} without a restart (incarnation {})",
                    snapshot.step, node.node_id, commit_index, node.commit_index, node.incarnation
                ));
            }

            self.last_seen.insert(node.node_id, (node.commit_index, node.incarnation));
        }

        Ok(())
    }
}
