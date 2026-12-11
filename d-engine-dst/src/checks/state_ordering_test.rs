//! Tests for check 11, State ordering (P2-1). The text behind it is in `state_ordering.rs`.
//!
//! Each test feeds one checker one or more snapshots, built with the helpers in `test_utils.rs`.
//! A cell reads `applied 8, commit 10, log 1..=12`: the node has applied up to 8, knows up to 10
//! is committed, and holds entries 1 to 12. Use `.applied(8, <digest>)`, `.committed(10)` and
//! `log(12, <term>)`. The digest does not matter to this check.
//!
//! Every test names the wrong implementation it is there to catch (R6): if that implementation
//! would still pass the test, the test proves nothing and must be changed.

use crate::check::Check;
use crate::checks::StateOrdering;
use crate::checks::test_utils::{NodeViewExt, entry, log, node, snapshot};

/// Normal life, including the edges where the three values are equal.
///
/// | step | node 1                           | node 2                            | node 3           |
/// |------|----------------------------------|-----------------------------------|------------------|
/// | 1    | applied 8, commit 10, log 1..=12 | applied 10, commit 10, log 1..=10 | all 0, log empty |
///
/// Expected: `Ok`. Node 2 has applied everything it knows is committed, and knows everything it
/// holds is committed. Node 3 has just started with nothing.
///
/// Catches: an implementation that uses `<` instead of `<=`, or that fails on an empty log.
#[test]
fn test_state_ordering_normal_and_equal_passes() {
    assert!(
        StateOrdering
            .check(&snapshot(
                1,
                vec![
                    node(1, log(12, 1)).committed(10).applied(8, 0),
                    node(2, log(10, 1)).committed(10).applied(10, 0),
                    node(3, vec![]),
                ],
            ))
            .is_ok()
    );
}

/// A node applied past what it knows is committed.
///
/// | step | node 1                            |
/// |------|-----------------------------------|
/// | 1    | applied 12, commit 10, log 1..=12 |
///
/// Expected: `Err`. Entries 11 and 12 may still be replaced by a new leader, and node 1 has
/// already run them.
///
/// Catches: an implementation that checks only `commit <= last log index`.
#[test]
fn test_state_ordering_applied_above_commit_fails() {
    let err = StateOrdering
        .check(&snapshot(
            1,
            vec![node(1, log(12, 1)).committed(10).applied(12, 0)],
        ))
        .unwrap_err();
    assert!(err.contains("applied 12 is above its commit 10"), "{err}");
}

/// A node knows an entry is committed that it does not hold.
///
/// | step | node 1                            |
/// |------|-----------------------------------|
/// | 1    | applied 8, commit 12, log 1..=10  |
///
/// Expected: `Err`. Node 1 would deliver entries 11 and 12 to its state machine, but it has
/// neither.
///
/// Catches: an implementation that checks only `applied <= commit`.
#[test]
fn test_state_ordering_commit_above_last_log_fails() {
    let err = StateOrdering
        .check(&snapshot(
            1,
            vec![node(1, log(10, 1)).committed(12).applied(8, 0)],
        ))
        .unwrap_err();
    assert!(
        err.contains("commit 12 is above its last log index 10"),
        "{err}"
    );
}

/// Every node is checked, not only the leader or the first one.
///
/// | step | node 1 (leader)                   | node 2 (follower)                 |
/// |------|-----------------------------------|-----------------------------------|
/// | 1    | applied 10, commit 10, log 1..=12 | applied 11, commit 10, log 1..=11 |
///
/// Expected: `Err` naming node 2.
///
/// Catches: an implementation that checks only the leader, or only the first node.
#[test]
fn test_state_ordering_checks_every_node_fails() {
    let err = StateOrdering
        .check(&snapshot(
            1,
            vec![
                node(1, log(12, 1)).leader().committed(10).applied(10, 0),
                node(2, log(11, 1)).committed(10).applied(11, 0),
            ],
        ))
        .unwrap_err();
    assert!(err.contains("node 2"), "{err}");
}

/// After a restart the ordering still holds, and is still checked.
///
/// | step | node 1                                     |
/// |------|--------------------------------------------|
/// | 1    | inc 0, applied 10, commit 12, log 1..=12   |
/// | 2    | inc 1, applied 10, commit 10, log 1..=11   |
/// | 3    | inc 2, applied 10, commit 10, log 1..=9    |
///
/// Step 2: power loss dropped entry 12; the node restarts with commit at its applied index. `Ok`.
/// Step 3: power loss dropped entry 10 from the log, but the state machine had already applied it.
/// `Err`: commit 10 is above the last entry, 9.
///
/// Catches: an implementation that skips the step after a restart (incarnation went up), as
/// checks 8 and 9 do for going backwards.
#[test]
fn test_state_ordering_checked_after_restart_fails() {
    let mut checker = StateOrdering;
    let snap = snapshot(1, vec![node(1, log(12, 1)).committed(12).applied(10, 0)]);
    assert!(checker.check(&snap).is_ok());
    let snap = snapshot(
        2,
        vec![node(1, log(11, 1)).incarnation(1).committed(10).applied(10, 0)],
    );
    assert!(checker.check(&snap).is_ok());
    let snap = snapshot(
        3,
        vec![node(1, log(9, 1)).incarnation(2).committed(10).applied(10, 0)],
    );
    let err = checker.check(&snap).unwrap_err();
    assert!(
        err.contains("commit 10 is above its last log index 9"),
        "{err}"
    );
}

/// A follower may know an entry is committed before its own copy is fsynced: it takes the leader's
/// commit index up to the last entry it holds in memory, durable or not.
///
/// | step | node 1 (follower)                                       |
/// |------|---------------------------------------------------------|
/// | 1    | applied 10, commit 12, log 1..=12, fsynced only 1..=10  |
///
/// Expected: `Ok`. Commit 12 is not above the last entry in `log`.
///
/// Catches: an implementation that reads `durable_log` instead of `log`: it would see 12 > 10.
#[test]
fn test_state_ordering_uses_log_not_durable_log_passes() {
    let snap = snapshot(
        1,
        vec![node(1, log(12, 1)).durable(log(10, 1)).committed(12).applied(10, 0)],
    );
    assert!(StateOrdering.check(&snap).is_ok());
}

/// The last log index is the index of the last entry, not the length of the log.
///
/// | step | node 1                                |
/// |------|---------------------------------------|
/// | 1    | applied 105, commit 110, log 101..=120 |
///
/// Entries 1 to 100 were purged after a snapshot, so the log starts at 101. Snapshots are off in
/// the simulation for now, but the checker must already read the last index the right way.
///
/// Expected: `Ok`. Commit 110 is not above the last entry, 120.
///
/// Catches: an implementation that uses the length of the log (20) as the last index.
#[test]
fn test_state_ordering_log_not_starting_at_one_passes() {
    let purged_log = (101..=120).map(|i| entry(i, 1, i)).collect();
    let snap = snapshot(1, vec![node(1, purged_log).committed(110).applied(105, 0)]);
    assert!(StateOrdering.check(&snap).is_ok());
}
