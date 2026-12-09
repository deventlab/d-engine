//! Check 6, Term and vote never go backwards (P1-1 + P1-3).
//!
//! Raft paper, Figure 2, persistent state on all servers: `currentTerm` is the "latest term server
//! has seen (initialized to 0 on first boot, increases monotonically)", and `votedFor` is the
//! "candidateId that received vote in current term (or null if none)". Both are "Updated on stable
//! storage before responding to RPCs". §5.2: "Each server will vote for at most one candidate in a
//! given term, on a first-come-first-served basis".
//!
//! Compare each node with the last snapshot in which it was seen:
//! - Its term must not go down.
//! - In the same term, a vote once cast must not change, and must not disappear: a node that
//!   forgets it voted could vote again for another candidate, and two leaders could win the same
//!   term. Casting a first vote (`None` to `Some`) is fine.
//! - When the term goes up, the vote may be anything: it is a vote in the new term.
//!
//! Restarts are no excuse. Term and vote are saved before the node answers, and the power-loss
//! model never loses them, so the same rules hold across a restart (`incarnation` going up). The
//! memory must survive restarts, and a node missing from some snapshots is compared with the last
//! time it was seen.

use std::collections::BTreeMap;

use crate::check::Check;
use crate::snapshot::ClusterSnapshot;

/// Remembers, per node and across restarts, the term and vote seen last time.
#[derive(Default)]
pub struct MonotonicTermVote {
    // Node ID -> (Last Term saved, Option<Voted Node ID>)
    term_history: BTreeMap<u32, (u64, Option<u32>)>,
}

impl Check for MonotonicTermVote {
    fn name(&self) -> &'static str {
        "term and vote never go backwards"
    }

    fn check(
        &mut self,
        snapshot: &ClusterSnapshot,
    ) -> Result<(), String> {
        for n in &snapshot.nodes {
            if let Some(&(last_term, last_vote)) = self.term_history.get(&n.node_id) {
                let term_went_back = n.current_term < last_term;
                let vote_changed =
                    n.current_term == last_term && last_vote.is_some() && n.voted_for != last_vote;

                if term_went_back || vote_changed {
                    return Err(format!(
                        "step {}: node {} went from (term {}, vote {:?}) to (term {}, vote {:?})",
                        snapshot.step, n.node_id, last_term, last_vote, n.current_term, n.voted_for
                    ));
                }
            }

            self.term_history.insert(n.node_id, (n.current_term, n.voted_for));
        }

        Ok(())
    }
}
