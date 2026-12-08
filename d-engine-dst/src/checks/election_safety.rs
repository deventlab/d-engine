//! Check 5, Election safety (P1-2).
//!
//! Raft paper, Figure 3: "Election Safety: at most one leader can be elected in a given term."
//! §5.2 explains how it is kept: "Each server will vote for at most one candidate in a given term,
//! on a first-come-first-served basis", and "The majority rule ensures that at most one candidate
//! can win the election for a particular term".
//!
//! Read the property per term, not per moment. Two nodes may claim to lead at the same moment if
//! their terms differ: an old leader cut off by a partition still believes it leads its old term
//! while a new leader leads a later term. That is legal. What is never legal is two different
//! nodes claiming the same term, whether in the same snapshot or in different snapshots.
//!
//! The check therefore needs memory across steps. A node that led term 6 and stepped down is no
//! longer `is_leader` in later snapshots, but term 6 still belongs to it: a second node claiming
//! term 6 later is a violation. The memory must also survive restarts (`incarnation` going up),
//! because a restart does not give anyone the right to lead a term that already had a leader.
//!
//! The same node claiming the same term in many snapshots is one leader, not many.

use std::collections::BTreeMap;

use crate::check::Check;
use crate::snapshot::ClusterSnapshot;

/// Remembers, across steps and restarts, which node claimed to lead each term.
#[derive(Default)]
pub struct ElectionSafety {
    // Term -> the node that claimed to lead it.
    leader_history: BTreeMap<u64, u32>,
}

impl Check for ElectionSafety {
    fn name(&self) -> &'static str {
        "election safety"
    }

    fn check(
        &mut self,
        snapshot: &ClusterSnapshot,
    ) -> Result<(), String> {
        for node in snapshot.nodes.iter().filter(|n| n.is_leader) {
            let leader = self.leader_history.entry(node.current_term).or_insert(node.node_id);

            // a/ Another node already claimed this term in an earlier step (or earlier in this one).
            // b/ Two nodes claim the same term in this snapshot.
            if *leader != node.node_id {
                return Err(format!(
                    "step {}: node {} claims to lead term {}, but node {} already claimed it",
                    snapshot.step, node.node_id, node.current_term, leader
                ));
            }
        }

        Ok(())
    }
}
