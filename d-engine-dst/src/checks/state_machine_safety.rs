//! Check 7, State machine safety (P1-4).
//!
//! Raft paper, Figure 3: "State Machine Safety: if a server has applied a log entry at a given
//! index to its state machine, no other server will ever apply a different log entry for the same
//! index". §5.4.3 adds: "all servers will apply exactly the same set of log entries to their state
//! machines, in the same order".
//!
//! So any two nodes that have applied up to the same index must hold the same state machine data.
//! The check compares the digest of that data (`sm_digest`) and never needs to understand it.
//!
//! "Two nodes" is read widely: they need not be seen at the same moment. Node 1 applied up to 20
//! at step 3 and node 2 reaches 20 at step 50: their digests must match. The same node before and
//! after a restart also counts as two nodes: after a power loss it may go back to an earlier
//! applied index and apply again, and when it reaches 20 again its data must match what it had
//! the first time. The memory must therefore survive restarts.
//!
//! The rule holds per index, not per node: nodes at different applied indexes are not compared,
//! and a node's digest changes every time it applies more.

use std::collections::BTreeMap;

use crate::check::Check;
use crate::snapshot::ClusterSnapshot;

/// Remembers, across steps and restarts, the state machine digest seen at each applied index.
#[derive(Default)]
pub struct StateMachineSafety {
    // Applied index -> (state machine digest, node that first showed it, step it was seen)
    applied_digests: BTreeMap<u64, (u64, u32, u64)>,
}

impl Check for StateMachineSafety {
    fn name(&self) -> &'static str {
        "state machine safety"
    }

    fn check(
        &mut self,
        snapshot: &ClusterSnapshot,
    ) -> Result<(), String> {
        for node in &snapshot.nodes {
            let (applied_digest, node_id, step) = self
                .applied_digests
                .entry(node.applied_index)
                .or_insert((node.sm_digest, node.node_id, snapshot.step));

            if node.sm_digest != *applied_digest {
                return Err(format!(
                    "step {}: node {} at applied {} has digest {}, but node {} had digest {} there at step {}",
                    snapshot.step,
                    node.node_id,
                    node.applied_index,
                    node.sm_digest,
                    node_id,
                    applied_digest,
                    step
                ));
            }
        }

        Ok(())
    }
}
