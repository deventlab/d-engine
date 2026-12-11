//! One file per invariant check, with its tests in a separate `*_test.rs` file.

mod committed_immutable;
mod committed_on_quorum;
mod election_safety;
mod leader_append_only;
mod leader_completeness;
mod log_matching;
mod monotonic_applied;
mod monotonic_commit;
mod monotonic_term_vote;
mod state_machine_safety;
mod state_ordering;
pub use committed_immutable::CommittedImmutable;
pub use committed_on_quorum::CommittedOnQuorum;
pub use election_safety::ElectionSafety;
pub use leader_append_only::LeaderAppendOnly;
pub use leader_completeness::LeaderCompleteness;
pub use log_matching::LogMatching;
pub use monotonic_applied::MonotonicApplied;
pub use monotonic_commit::MonotonicCommit;
pub use monotonic_term_vote::MonotonicTermVote;
pub use state_machine_safety::StateMachineSafety;
pub use state_ordering::StateOrdering;

#[cfg(test)]
mod committed_immutable_test;
#[cfg(test)]
mod committed_on_quorum_test;
#[cfg(test)]
mod election_safety_test;
#[cfg(test)]
mod leader_append_only_test;
#[cfg(test)]
mod leader_completeness_test;
#[cfg(test)]
mod log_matching_test;
#[cfg(test)]
mod monotonic_applied_test;
#[cfg(test)]
mod monotonic_commit_test;
#[cfg(test)]
mod monotonic_term_vote_test;
#[cfg(test)]
mod state_machine_safety_test;
#[cfg(test)]
mod state_ordering_test;
#[cfg(test)]
mod test_utils;
