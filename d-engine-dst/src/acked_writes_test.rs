//! Tests for C-1, No acknowledged write is lost. The text behind it is in `acked_writes.rs`.
//!
//! Each test gives the end of one run: the writes the client was told succeeded (`acked`), and
//! per node what its state machine applied, written `index -> write`. For example `15 -> w37`
//! means log index 15 applied write number 37.
//!
//! Every test names the wrong implementation it is there to catch (R6): if that implementation
//! would still pass the test, the test proves nothing and must be changed.

use crate::acked_writes::check_acked_writes;
use std::collections::{BTreeMap, BTreeSet};

/// Normal end of a run, with writes whose outcome the client does not know.
///
/// acked: w1, w2
///
/// | node 1                    | node 2                    | node 3                    |
/// |---------------------------|---------------------------|---------------------------|
/// | 2 -> w1, 3 -> w2, 4 -> w3 | 2 -> w1, 3 -> w2, 4 -> w3 | 2 -> w1, 3 -> w2, 4 -> w3 |
///
/// w3 timed out on the client but was committed anyway. Index 1 is the leader's own first entry,
/// not a client write. Expected: `Ok`.
///
/// Catches: an implementation that also complains about writes on the nodes that are not in
/// `acked` (w3 has an unknown outcome, so it may be there).
#[test]
fn test_acked_writes_all_present_passes() {
    let acked = BTreeSet::from([1, 2]); // acked: w1, w2

    let applied = BTreeMap::from([
        (1, BTreeMap::from([(2, 1), (3, 2), (4, 3)])), // node 1: 2 -> w1, 3 -> w2, 4 -> w3
        (2, BTreeMap::from([(2, 1), (3, 2), (4, 3)])), // node 2
        (3, BTreeMap::from([(2, 1), (3, 2), (4, 3)])), // node 3
    ]);

    assert!(check_acked_writes(&acked, &applied).is_ok());
}

/// An acknowledged write is missing on one node.
///
/// acked: w1, w2
///
/// | node 1            | node 2            | node 3   |
/// |-------------------|-------------------|----------|
/// | 2 -> w1, 3 -> w2  | 2 -> w1, 3 -> w2  | 2 -> w1  |
///
/// Expected: `Err` naming w2 and node 3.
///
/// Catches: an implementation that checks only one node, or that is satisfied when the write is on
/// some node.
#[test]
fn test_acked_writes_missing_on_one_node_fails() {
    let acked = BTreeSet::from([1, 2]);

    let applied = BTreeMap::from([
        (1, BTreeMap::from([(2, 1), (3, 2)])),
        (2, BTreeMap::from([(2, 1), (3, 2)])),
        (3, BTreeMap::from([(2, 1)])),
    ]);

    let err = check_acked_writes(&acked, &applied).unwrap_err();
    assert!(err.contains("write 2: missing on node 3"), "{err}");
}

/// An acknowledged write is missing on every node, for example after all nodes lost power.
///
/// acked: w1, w2
///
/// | node 1   | node 2   | node 3   |
/// |----------|----------|----------|
/// | 2 -> w1  | 2 -> w1  | 2 -> w1  |
///
/// Expected: `Err` naming w2. The nodes agree with each other, but they all lost it.
///
/// Catches: an implementation that only compares nodes with each other, never with `acked`.
#[test]
fn test_acked_writes_missing_everywhere_fails() {
    let acked = BTreeSet::from([1, 2]);

    let applied = BTreeMap::from([
        (1, BTreeMap::from([(2, 1)])),
        (2, BTreeMap::from([(2, 1)])),
        (3, BTreeMap::from([(2, 1)])),
    ]);

    let err = check_acked_writes(&acked, &applied).unwrap_err();
    for node in 1..=3 {
        assert!(
            err.contains(&format!("write 2: missing on node {node}")),
            "{err}"
        );
    }
}

/// An acknowledged write is at different log indexes on two nodes.
///
/// acked: w1, w2
///
/// | node 1            | node 2            | node 3            |
/// |-------------------|-------------------|-------------------|
/// | 2 -> w1, 3 -> w2  | 2 -> w1, 3 -> w2  | 2 -> w1, 4 -> w2  |
///
/// Expected: `Err` naming w2 and its two indexes.
///
/// Catches: an implementation that checks only that the write is present.
#[test]
fn test_acked_writes_different_index_fails() {
    let acked = BTreeSet::from([1, 2]);

    let applied = BTreeMap::from([
        (1, BTreeMap::from([(2, 1), (3, 2)])),
        (2, BTreeMap::from([(2, 1), (3, 2)])),
        (3, BTreeMap::from([(2, 1), (4, 2)])),
    ]);

    let err = check_acked_writes(&acked, &applied).unwrap_err();
    assert!(
        err.contains("write 2: at index 4 on node 3, but at index 3 on node 1"),
        "{err}"
    );
}

/// An acknowledged write was applied twice on one node.
///
/// acked: w1
///
/// | node 1            | node 2   | node 3   |
/// |-------------------|----------|----------|
/// | 2 -> w1, 3 -> w1  | 2 -> w1  | 2 -> w1  |
///
/// The client sent w1 once, so a second copy means the engine appended it twice. Expected: `Err`
/// naming w1 and node 1.
///
/// Catches: an implementation that collects the writes of a node into a set and so never sees the
/// second copy.
#[test]
fn test_acked_writes_applied_twice_fails() {
    let acked = BTreeSet::from([1]);

    let applied = BTreeMap::from([
        (1, BTreeMap::from([(2, 1), (3, 1)])),
        (2, BTreeMap::from([(2, 1)])),
        (3, BTreeMap::from([(2, 1)])),
    ]);

    let err = check_acked_writes(&acked, &applied).unwrap_err();
    assert!(
        err.contains("write 1: applied 2 times on node 1, at indexes [2, 3]"),
        "{err}"
    );
}

/// Two acknowledged writes are lost: both are reported.
///
/// acked: w1, w2, w3
///
/// | node 1   | node 2   | node 3   |
/// |----------|----------|----------|
/// | 2 -> w1  | 2 -> w1  | 2 -> w1  |
///
/// Expected: `Err` naming both w2 and w3.
///
/// Catches: an implementation that stops at the first lost write.
#[test]
fn test_acked_writes_reports_every_lost_write_fails() {
    let acked = BTreeSet::from([1, 2, 3]);

    let applied = BTreeMap::from([
        (1, BTreeMap::from([(2, 1)])),
        (2, BTreeMap::from([(2, 1)])),
        (3, BTreeMap::from([(2, 1)])),
    ]);

    let err = check_acked_writes(&acked, &applied).unwrap_err();
    for write in [2, 3] {
        assert!(
            err.contains(&format!("write {write}: missing on node 1")),
            "{err}"
        );
    }
}
