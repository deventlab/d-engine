//! Tests for check 4, Leader completeness (P0-4). The Raft paper text behind it is in
//! `leader_completeness.rs`.
//!
//! Each test builds snapshots by hand with the helpers in `test_utils.rs`. This check has memory,
//! so most tests feed one checker two snapshots in order. Logs are written as `index(term)`.

use crate::check::Check;
use crate::checks::LeaderCompleteness;
use crate::test_utils::{NodeViewExt, entry, log, log_then, node, snapshot};

/// Step 1: node 1 leads and has committed some entries on a majority. Step 2: node 1 crashed and
/// node 2, which holds every committed entry, wins a higher term. Expected: both steps `Ok`.
#[test]
fn test_leader_completeness_new_leader_holds_all_committed_passes() {
    let mut checker = LeaderCompleteness::default();
    let r = checker.check(&snapshot(
        1,
        vec![
            node(1, log_then(log(1, 1), &[entry(2, 2, 0)])).committed(2).term(2).leader(),
            node(2, log_then(log(1, 1), &[entry(2, 2, 0)])).committed(2).term(2),
            node(3, log(1, 1)).committed(1).term(1),
        ],
    ));

    assert!(r.is_ok());

    let r = checker.check(&snapshot(
        2,
        vec![
            node(1, log_then(log(1, 1), &[entry(2, 2, 0)])).committed(2).term(2),
            node(2, log_then(log(1, 1), &[entry(2, 2, 0)])).committed(2).term(3).leader(),
            node(3, log(1, 1)).committed(1).term(1),
        ],
    ));

    assert!(r.is_ok());
}

/// A leader of a later term lacks a committed entry.
///
/// | step | node 1               | node 2           | node 3                     |
/// |------|----------------------|------------------|----------------------------|
/// | 2    | leader t2, `1(1) 2(2)`, commit 2 | t2, `1(1) 2(2)`, commit 2 | **leader t3**, `1(1)` |
///
/// Index 2 is committed in term 2 (nodes 1 and 2 know it, both in term 2). Node 3 leads term 3,
/// after that, so it must hold index 2 and does not. In a correct cluster node 3 cannot win: node
/// 2's last entry `2(2)` is newer than node 3's `1(1)`, so node 2 refuses its vote. Node 1 still
/// claiming term 2 is a stale leader and is allowed.
#[test]
fn test_leader_completeness_new_leader_missing_committed_entry_fails() {
    let mut checker = LeaderCompleteness::default();
    let r = checker.check(&snapshot(
        1,
        vec![
            node(1, log_then(log(1, 1), &[entry(2, 2, 0)])).committed(1).term(2).leader(),
            node(2, log(1, 1)).committed(1).term(1),
        ],
    ));

    assert!(r.is_ok());

    let r = checker.check(&snapshot(
        2,
        vec![
            node(1, log_then(log(1, 1), &[entry(2, 2, 0)])).committed(2).term(2).leader(),
            node(2, log_then(log(1, 1), &[entry(2, 2, 0)])).committed(2).term(2),
            node(3, log(1, 1)).committed(1).term(3).leader(),
        ],
    ));

    assert!(r.is_err());
}

/// Same as above, but the new leader holds *another* entry at the committed index.
///
/// | step | node 1               | node 2           | node 3                          |
/// |------|----------------------|------------------|---------------------------------|
/// | 2    | leader t2, `1(1) 2(2)`, commit 2 | t2, `1(1) 2(2)`, commit 2 | **leader t3**, `1(1) 2(1)` |
///
/// Node 3's `2(1)` is an old uncommitted entry from term 1, not the committed `2(2)`. Having some
/// entry at index 2 is not enough: it must match in term and digest. A check that only asks
/// "does the leader have index 2?" passes the test above but fails this one.
#[test]
fn test_leader_completeness_new_leader_holds_other_entry_at_committed_index_fails() {
    let mut checker = LeaderCompleteness::default();
    let r = checker.check(&snapshot(
        1,
        vec![
            node(1, log_then(log(1, 1), &[entry(2, 2, 0)])).committed(1).term(2).leader(),
            node(2, log(1, 1)).committed(1).term(1),
            node(3, log(1, 1)).committed(1).term(1),
        ],
    ));

    assert!(r.is_ok());

    let r = checker.check(&snapshot(
        2,
        vec![
            node(1, log_then(log(1, 1), &[entry(2, 2, 0)])).committed(2).term(2).leader(),
            node(2, log_then(log(1, 1), &[entry(2, 2, 0)])).committed(2).term(2),
            node(3, log_then(log(1, 1), &[entry(2, 1, 1)])).committed(1).term(3).leader(),
        ],
    ));

    assert!(r.unwrap_err().contains("index 2"));
}

/// Node 1 leads in term 1 and is cut off from the cluster, still believing it leads. Nodes 2 and
/// 3 elect node 2 in term 2, which writes and commits a new entry. Node 1, the old leader, does
/// not hold that entry. The paper only requires leaders of higher terms to hold it. Expected:
/// `Ok`.
#[test]
fn test_leader_completeness_stale_leader_of_older_term_passes() {
    let mut checker = LeaderCompleteness::default();
    let r = checker.check(&snapshot(
        1,
        vec![
            node(1, log(1, 1)).term(1).leader(),
            node(2, log_then(log(1, 1), &[entry(2, 2, 0)])).committed(2).term(2).leader(),
            node(3, log_then(log(1, 1), &[entry(2, 2, 0)])).committed(2).term(2),
        ],
    ));

    assert!(r.is_ok());
}

/// Step 1: an entry is committed. Step 2: every node has restarted, so every commit index is back
/// at 0 (commit is volatile), and a node missing that entry announces itself leader of a higher
/// term. Step 2 alone shows nothing committed, so only memory of step 1 can catch it. Expected:
/// step 1 `Ok`, step 2 `Err` naming the index.
#[test]
fn test_leader_completeness_entry_committed_before_restart_fails() {
    let mut checker = LeaderCompleteness::default();
    let r = checker.check(&snapshot(
        1,
        vec![
            node(1, log(1, 1)).committed(1).term(2),
            node(2, log_then(log(1, 1), &[entry(2, 2, 0)])).committed(2).term(2),
            node(3, log_then(log(1, 1), &[entry(2, 2, 0)])).committed(2).term(2).leader(),
        ],
    ));

    assert!(r.is_ok());

    let r = checker.check(&snapshot(
        2,
        vec![
            node(1, log(1, 1)).term(3).leader(),
            node(2, log_then(log(1, 1), &[entry(2, 2, 0)])).term(2),
            node(3, log_then(log(1, 1), &[entry(2, 2, 0)])).term(2),
        ],
    ));

    assert!(r.unwrap_err().contains("index 2"));
}

/// Figure 8: an entry written in term 1 is committed only in term 3, together with a term-3 entry.
/// A stale leader of term 2 does not hold it. Term 2 is before the commit term 3, so this is legal.
/// Same story as question 2 of the 2026-12-06 review notes. A check that compares the leader's term
/// with the entry's own term (1) instead of its commit term (3) raises a false alarm here.
/// Expected: `Ok`.
#[test]
fn test_leader_completeness_stale_leader_before_commit_term_of_old_entry_passes() {
    let mut checker = LeaderCompleteness::default();
    let r = checker.check(&snapshot(
        1,
        vec![
            node(1, log(1, 1)).committed(1).term(2).leader(),
            node(2, log_then(log(1, 1), &[entry(2, 1, 0), entry(3, 3, 0)]))
                .committed(3)
                .term(3),
            node(3, log_then(log(1, 1), &[entry(2, 1, 0), entry(3, 3, 0)]))
                .committed(3)
                .term(3)
                .leader(),
        ],
    ));

    assert!(r.is_ok());
}

/// The first time index 2 is seen committed, two nodes know it: one in term 3, one already in term
/// 5. The commit term is estimated as 3, the lowest. A leader of term 4 lacking index 2 must be
/// caught. A check that takes the highest term (5) would skip that leader. Expected: `Err` naming
/// index 2.
#[test]
fn test_leader_completeness_commit_term_is_lowest_knower_term_fails() {
    let mut checker = LeaderCompleteness::default();
    let r = checker.check(&snapshot(
        1,
        vec![
            node(1, log(1, 1)).committed(1).term(4).leader(),
            node(2, log_then(log(1, 1), &[entry(2, 2, 0)])).committed(2).term(3),
            node(3, log_then(log(1, 1), &[entry(2, 2, 0)])).committed(2).term(5),
        ],
    ));

    assert!(r.is_err());
}

/// The commit term estimate keeps the lowest value seen over all steps, not only the first one.
///
/// | step | node 1                 | node 2                    | node 3                    |
/// |------|------------------------|---------------------------|---------------------------|
/// | 1    | t3, `1(1)`, commit 1   | t3, `1(1) 2(2)`, commit 1 | t5, `1(1) 2(2)`, commit 2 |
/// | 2    | t3, `1(1)`, commit 1   | t3, `1(1) 2(2)`, commit 2 | t5, `1(1) 2(2)`, commit 2 |
/// | 3    | **leader t4**, `1(1)`  | t3, `1(1) 2(2)`, commit 2 | t5, `1(1) 2(2)`, commit 2 |
///
/// At step 1 only node 3, already in term 5, knows index 2 is committed, so the first estimate of
/// its commit term is 5. At step 2 node 2, in term 3, also knows it: the estimate must drop to 3.
/// Each estimate is at or above the real commit term, so the lowest one is the closest and still
/// safe. At step 3 node 1 leads term 4 without index 2; 4 > 3, so it must be caught.
///
/// Step 1 cannot happen in a correct cluster (the leader learns a commit before any follower); it
/// is built by hand to reach the case where the first estimate is too high.
///
/// Catches: a check that records the estimate only the first time it sees the entry committed. It
/// keeps 5, `4 > 5` is false, and the leader is skipped. Expected: steps 1 and 2 `Ok`, step 3
/// `Err` naming index 2.
#[test]
fn test_leader_completeness_commit_term_estimate_lowered_by_later_step_fails() {
    let mut checker = LeaderCompleteness::default();
    let r = checker.check(&snapshot(
        1,
        vec![
            node(1, log(1, 1)).committed(1).term(3),
            node(2, log_then(log(1, 1), &[entry(2, 2, 0)])).committed(1).term(3),
            node(3, log_then(log(1, 1), &[entry(2, 2, 0)])).committed(2).term(5),
        ],
    ));

    assert!(r.is_ok());

    let r = checker.check(&snapshot(
        2,
        vec![
            node(1, log(1, 1)).committed(1).term(3),
            node(2, log_then(log(1, 1), &[entry(2, 2, 0)])).committed(2).term(3),
            node(3, log_then(log(1, 1), &[entry(2, 2, 0)])).committed(2).term(5),
        ],
    ));

    assert!(r.is_ok());

    let r = checker.check(&snapshot(
        3,
        vec![
            node(1, log(1, 1)).committed(1).term(4).leader(),
            node(2, log_then(log(1, 1), &[entry(2, 2, 0)])).committed(2).term(3),
            node(3, log_then(log(1, 1), &[entry(2, 2, 0)])).committed(2).term(5),
        ],
    ));

    let err = r.expect_err("node 1 leads term 4 without index 2, committed in term 3");
    assert!(err.contains("index 2"), "{err}");
}

/// A leader of term 3 lacks twenty committed entries, indexes 2 to 21. The error names the lowest,
/// index 2, on every run: the report is part of what a seed replays, so which missing entry it
/// names must not depend on map iteration order. Expected: `Err` naming index 2.
#[test]
fn test_leader_completeness_reports_lowest_missing_index_fails() {
    let mut checker = LeaderCompleteness::default();
    let r = checker.check(&snapshot(
        1,
        vec![
            node(1, log(1, 1)).committed(1).term(3).leader(),
            node(2, log(21, 1)).committed(21).term(2),
            node(3, log(21, 1)).committed(21).term(2),
        ],
    ));

    let err = r.unwrap_err();
    assert!(err.contains("index 2 "), "{err}");
}
