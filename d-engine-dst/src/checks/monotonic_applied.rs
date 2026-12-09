//! Check 8, Applied never goes backwards while running (P1-6).
//!
//! P1-6: a node's applied index does not go back while it runs. After a restart it may go back to
//! the last position its state machine saved, and apply again from there. Raft paper, Figure 2:
//! `lastApplied` is volatile state ("index of highest log entry applied to state machine
//! (initialized to 0, increases monotonically)"), and "If commitIndex > lastApplied: increment
//! lastApplied, apply log[lastApplied] to state machine".
//!
//! So compare each node with the last snapshot in which it was seen:
//! - Same `incarnation` (no restart in between): `applied_index` must not go down. A node that
//!   un-applies entries while running would apply them a second time, and a transfer would be paid
//!   twice.
//! - `incarnation` went up (it restarted after a power loss): any `applied_index` is allowed. From
//!   then on, the new value is the one to compare with.
//!
//! Only the order is checked here. Whether the data after a restart matches its applied index is
//! check 7's job: reaching an index with a different digest than before is a violation there.
//!
//! The memory survives restarts and absences: a node missing from some snapshots is compared with
//! the last time it was seen. Each node is compared only with its own past, never with other nodes.

use std::collections::BTreeMap;

use crate::check::Check;
use crate::snapshot::ClusterSnapshot;

/// Remembers, per node and across restarts, the incarnation and applied index seen last time.
#[derive(Default)]
pub struct MonotonicApplied {
    // Node id -> (applied index, incarnation) seen last time
    last_seen: BTreeMap<u32, (u64, u32)>,
}

impl Check for MonotonicApplied {
    fn name(&self) -> &'static str {
        "applied never goes backwards while running"
    }

    fn check(
        &mut self,
        snapshot: &ClusterSnapshot,
    ) -> Result<(), String> {
        for node in &snapshot.nodes {
            if let Some((applied_index, incarnation)) = self.last_seen.get(&node.node_id)
                && *incarnation == node.incarnation
                && node.applied_index < *applied_index
            {
                return Err(format!(
                    "step {}: node {} went from applied {} back to {} without a restart (incarnation {})",
                    snapshot.step,
                    node.node_id,
                    applied_index,
                    node.applied_index,
                    node.incarnation
                ));
            }

            self.last_seen.insert(node.node_id, (node.applied_index, node.incarnation));
        }

        Ok(())
    }
}
