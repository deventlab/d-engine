//! Check 11, State ordering (P2-1, without the snapshot and purge parts).
//!
//! P2-1: `purged <= snapshot <= applied <= committed <= last log index`. Snapshots are not in
//! scope yet, so this checks the last three: on every node, at every step,
//! `applied_index <= commit_index <= last index in log`.
//!
//! - `applied <= commit`: the state machine only runs entries known to be committed. A node that
//!   applied entry 12 while it knew only up to 11 was committed may have run an entry that a new
//!   leader later replaces: its data then holds a write no other node has.
//! - `commit <= last log index`: a node cannot know an entry is committed if it does not hold it.
//!   A follower takes the leader's commit index only up to the last entry it has.
//!
//! This is checked at every step, the step after a restart included: a restarted node starts with
//! commit equal to its last applied index, and its log is what survived the power loss. Check 9
//! leaves "after a restart, commit >= applied" to this check.
//!
//! Use `log` (what the engine holds now), not `durable_log`. Every node is checked, leader or not.

use crate::check::Check;
use crate::snapshot::ClusterSnapshot;

#[derive(Default)]
pub struct StateOrdering;

impl Check for StateOrdering {
    fn name(&self) -> &'static str {
        "state ordering"
    }

    fn check(
        &mut self,
        snapshot: &ClusterSnapshot,
    ) -> Result<(), String> {
        for node in &snapshot.nodes {
            let last_index = node.log.last().map_or(0, |stored| stored.view.index);
            if node.applied_index > node.commit_index {
                return Err(format!(
                    "step {}: node {} applied {} is above its commit {}",
                    snapshot.step, node.node_id, node.applied_index, node.commit_index
                ));
            }
            if node.commit_index > last_index {
                return Err(format!(
                    "step {}: node {} commit {} is above its last log index {}",
                    snapshot.step, node.node_id, node.commit_index, last_index
                ));
            }
        }
        Ok(())
    }
}
