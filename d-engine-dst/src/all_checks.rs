//! All invariant checks together: the one place where every check meets every step.
//!
//! The simulation builds one `AllChecks` at the start of a run and hands it each step's snapshot,
//! in step order. Each check is built once and lives for the whole run, so checks that remember
//! earlier steps (5 to 10) see every step. Each check owns exactly one rule; a bug is reported by
//! the check whose rule it breaks, not by several.
//!
//! A check does not know about the others. A rule that sounds like it belongs to two checks lives
//! in one, and that check's module doc says so (for example term going backwards: check 6, not
//! check 10).

use crate::check::Check;
use crate::checks::{
    CommittedImmutable, CommittedOnQuorum, ElectionSafety, LeaderAppendOnly, LeaderCompleteness,
    LogMatching, MonotonicApplied, MonotonicCommit, MonotonicTermVote, StateMachineSafety,
    StateOrdering,
};
use crate::snapshot::ClusterSnapshot;

pub struct AllChecks {
    checks: Vec<Box<dyn Check>>,
}

impl AllChecks {
    /// Every invariant check, each built fresh, in the order of their numbers.
    pub fn new() -> Self {
        Self {
            checks: vec![
                Box::new(CommittedOnQuorum::default()),
                Box::new(CommittedImmutable::default()),
                Box::new(LogMatching),
                Box::new(LeaderCompleteness::default()),
                Box::new(ElectionSafety::default()),
                Box::new(MonotonicTermVote::default()),
                Box::new(StateMachineSafety::default()),
                Box::new(MonotonicApplied::default()),
                Box::new(MonotonicCommit::default()),
                Box::new(LeaderAppendOnly::default()),
                Box::new(StateOrdering),
            ],
        }
    }

    /// The names of the checks, in the order they run.
    pub fn names(&self) -> Vec<&'static str> {
        self.checks.iter().map(|c| c.name()).collect()
    }

    /// Runs every check on one step's snapshot. If any fail, the error lists all of them.
    pub fn check(
        &mut self,
        snapshot: &ClusterSnapshot,
    ) -> Result<(), String> {
        // Run every check, even after one fails, so the error shows every rule broken at this step.
        let errors: Vec<String> = self
            .checks
            .iter_mut()
            .filter_map(|c| c.check(snapshot).err().map(|e| format!("{}: {}", c.name(), e)))
            .collect();
        if errors.is_empty() {
            Ok(())
        } else {
            Err(errors.join("\n"))
        }
    }
}

impl Default for AllChecks {
    fn default() -> Self {
        Self::new()
    }
}
