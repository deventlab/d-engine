//! Tests for check 2, Committed entries never change (P0-2). The Raft paper text behind it is in
//! `committed_immutable.rs`.
//!
//! Each test builds snapshots by hand. This check has memory, so most tests feed it two or more
//! snapshots in order.

use crate::check::{Check, FULL_CHECK_EVERY};
use crate::checks::CommittedImmutable;
use crate::test_utils::{NodeViewExt, entry, log, node, snapshot};

/// Nothing changes between two steps.
#[test]
fn test_committed_immutable_unchanged_log_passes() {
    let mut check = CommittedImmutable::default();
    let snap = snapshot(
        1,
        vec![
            node(1, log(5, 1)).committed(5),
            node(2, log(5, 1)).committed(5),
            node(3, log(5, 1)).committed(5),
        ],
    );
    assert!(check.check(&snap).is_ok());
    let snap = snapshot(
        2,
        vec![
            node(1, log(5, 1)).committed(5),
            node(2, log(5, 1)).committed(5),
            node(3, log(5, 1)).committed(5),
        ],
    );
    assert!(check.check(&snap).is_ok());
}

/// Entry 6 is above every node's commit index, so it was never committed, and replacing it is
/// legal: a new leader overwrites a follower's uncommitted tail. A check that records every entry
/// in the log, instead of only committed ones, fails here.
#[test]
fn test_committed_immutable_uncommitted_entry_replaced_passes() {
    let mut check = CommittedImmutable::default();
    let mut tail_old = log(5, 1);
    tail_old.push(entry(6, 1, 6001));
    let snap = snapshot(
        1,
        vec![
            node(1, log(5, 1)).committed(5),
            node(2, tail_old).committed(5),
            node(3, log(5, 1)).committed(5),
        ],
    );
    assert!(check.check(&snap).is_ok());

    let mut tail_new = log(5, 1);
    tail_new.push(entry(6, 2, 6002));
    let snap = snapshot(
        2,
        vec![
            node(1, tail_new.clone()).committed(5),
            node(2, tail_new).committed(5),
            node(3, log(5, 1)).committed(5),
        ],
    );
    assert!(check.check(&snap).is_ok());
}

/// Same index, same term, different content. A check that compares only the term misses this
/// (P1-7 explains how a leader overwriting its own entry produces it).
#[test]
fn test_committed_immutable_same_term_other_content_fails() {
    let mut check = CommittedImmutable::default();
    let snap = snapshot(
        1,
        vec![
            node(1, log(5, 1)).committed(5),
            node(2, log(5, 1)).committed(5),
            node(3, log(5, 1)).committed(5),
        ],
    );
    assert!(check.check(&snap).is_ok());

    let mut changed = log(5, 1);
    changed[4] = entry(5, 1, 9999);
    let snap = snapshot(
        FULL_CHECK_EVERY,
        vec![
            node(1, log(5, 1)).committed(5),
            node(2, changed).committed(5),
            node(3, log(5, 1)).committed(5),
        ],
    );
    let err = check.check(&snap).unwrap_err();
    assert!(err.contains("index 5"), "{err}");
}

/// One follower is behind: it does not hold the newest entries the other two have committed.
/// Expected: `Ok`.
/// A check that treats a missing entry as a change raises a false alarm here.
#[test]
fn test_committed_immutable_lagging_follower_passes() {
    let mut check = CommittedImmutable::default();
    let snap = snapshot(
        1,
        vec![
            node(1, log(2, 1)).committed(2),
            node(2, log(5, 1)).committed(5),
            node(3, log(6, 1)).committed(3),
        ],
    );
    assert!(check.check(&snap).is_ok());
}

/// Raft paper, Figure 8(e): two nodes have committed an entry at some index. The third node
/// holds a different entry at that index, written by a leader that crashed before replicating
/// it, and its own commit index is below that index. Expected: `Ok`.
/// A check that compares every node's whole log, instead of only the part within its own commit index, raises a false alarm here.
#[test]
fn test_committed_immutable_stale_uncommitted_copy_passes() {
    let mut check = CommittedImmutable::default();
    let mut diff_term_logs = log(1, 1);
    diff_term_logs.push(entry(2, 2, 6002));
    let snap = snapshot(
        1,
        vec![
            node(1, diff_term_logs).committed(1),
            node(2, log(2, 1)).committed(2),
            node(3, log(2, 1)).committed(2),
        ],
    );
    assert!(check.check(&snap).is_ok());
}

/// Step 1: every node has committed the same entries. Step 2: every node holds a different
/// entry at one of those indexes, all in the same way, so step 2 alone looks consistent.
/// Expected: step 1 `Ok`, step 2 `Err` naming that index.
/// A check that forgets between steps misses this.
#[test]
fn test_committed_immutable_all_nodes_change_together_fails() {
    let mut check = CommittedImmutable::default();
    let snap = snapshot(
        1,
        vec![
            node(1, log(5, 1)).committed(5),
            node(2, log(5, 1)).committed(5),
            node(3, log(5, 1)).committed(5),
        ],
    );
    assert!(check.check(&snap).is_ok());

    let mut changed = log(4, 1);
    changed.push(entry(5, 2, 5002));
    let snap = snapshot(
        FULL_CHECK_EVERY,
        vec![
            node(1, changed.clone()).committed(5),
            node(2, changed.clone()).committed(5),
            node(3, changed).committed(5),
        ],
    );
    let err = check.check(&snap).unwrap_err();
    assert!(err.contains("index 5"), "{err}");
}

/// Bug: a leader counts copies of an entry from an older term and calls it committed. The
/// paper forbids this (§5.4.2, Figure 8): "Raft never commits log entries from previous terms
/// by counting replicas".
///
/// ```text
///          node 1             node 2             node 3
/// before   1 2 3(t1)          1 2                1 2 3(t2)   node 3 led term 2, crashed
/// step 1   1 2 3(t1)          1 2 3(t1)          1 2 3(t2)   node 1 leads term 3, copies
///          commit 3 (bug)                        (down)      3(t1) to node 2: "2 of 3 hold it"
/// step 2   1 2 3(t1)          1 2 3(t2) 4(t4)    1 2 3(t2) 4(t4)
///          (down)             commit 4           commit 4    node 3 wins term 4, overwrites 3
/// ```
///
/// Node 3 can win node 2's vote: its last entry is term 2, newer than node 2's term 1.
/// Expected: step 1 `Ok`, entry 3 really is on a majority. Step 2 `Err` at index 3: a
/// committed entry changed.
#[test]
fn test_committed_immutable_old_term_entry_committed_by_counting_then_overwritten_fails() {
    let mut check = CommittedImmutable::default();
    let mut step1_node3_logs = log(2, 1);
    step1_node3_logs.push(entry(3, 2, 6002));

    let snap = snapshot(
        1,
        vec![
            node(1, log(3, 1)).committed(3),
            node(2, log(3, 1)).committed(0),
            node(3, step1_node3_logs).committed(0),
        ],
    );
    assert!(check.check(&snap).is_ok());

    let mut step2_node2_changed = log(2, 1);
    step2_node2_changed.push(entry(3, 2, 6002));
    step2_node2_changed.push(entry(4, 4, 5002));
    let snap = snapshot(
        2,
        vec![
            node(1, log(3, 1)).committed(3),
            node(2, step2_node2_changed.clone()).committed(4),
            node(3, step2_node2_changed).committed(4),
        ],
    );
    let err = check.check(&snap).unwrap_err();
    assert!(err.contains("index 3"), "{err}");
}

/// Between full checks, a node that commits a changed entry is caught at that step. Entry 5
/// from term 1 is committed on nodes 1 and 3. Node 2 lags at 4, then commits a different entry
/// 5 from term 2: the first index after the commit index the check remembers for node 2.
#[test]
fn test_committed_immutable_follower_commits_changed_entry_next_index_fails() {
    let mut check = CommittedImmutable::default();
    let snap = snapshot(
        1,
        vec![
            node(1, log(5, 1)).committed(5),
            node(2, log(4, 1)).committed(4),
            node(3, log(5, 1)).committed(5),
        ],
    );
    assert!(check.check(&snap).is_ok());

    let mut changed = log(4, 1);
    changed.push(entry(5, 2, 5002));
    let snap = snapshot(
        2,
        vec![
            node(1, log(5, 1)).committed(5),
            node(2, changed).committed(5),
            node(3, log(5, 1)).committed(5),
        ],
    );
    let err = check.check(&snap).unwrap_err();
    assert!(err.contains("index 5"), "{err}");
}
