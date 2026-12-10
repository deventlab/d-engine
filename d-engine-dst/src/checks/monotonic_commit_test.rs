//! Tests for check 9, Commit never goes backwards while running (P1-5). The text behind it is in
//! `monotonic_commit.rs`.
//!
//! Each test feeds one checker several snapshots in order, built with the helpers in
//! `test_utils.rs`. A cell reads `commit 20, inc 0`: the node knows entries up to 20 are committed
//! and has restarted 0 times. Use `.committed(20)` to set it.
//!
//! Every test names the wrong implementation it is there to catch (R6): if that implementation
//! would still pass the test, the test proves nothing and must be changed.

use crate::check::Check;
use crate::checks::MonotonicCommit;
use crate::checks::test_utils::{NodeViewExt, log, node, snapshot};

/// Normal life: nodes learn of commits at different speeds, and sometimes learn nothing new
/// between two steps.
///
/// | step | node 1             | node 2             |
/// |------|--------------------|--------------------|
/// | 1    | commit 10, inc 0   | commit 5, inc 0    |
/// | 2    | commit 20, inc 0   | commit 5, inc 0    |
/// | 3    | commit 20, inc 0   | commit 8, inc 0    |
///
/// Expected: every step `Ok`.
///
/// Catches: an implementation that requires commit to grow at every step (node 1 at step 3,
/// node 2 at step 2), that reports any change as an error (node 1 at step 2), or that compares a
/// node with other nodes (node 2 is always behind node 1).
#[test]
fn test_monotonic_commit_grows_or_stays_passes() {
    let mut checker = MonotonicCommit::default();
    let r = checker.check(&snapshot(
        1,
        vec![
            node(1, log(1, 1)).committed(10),
            node(2, log(1, 1)).committed(5),
        ],
    ));
    assert!(r.is_ok());
    let r = checker.check(&snapshot(
        2,
        vec![
            node(1, log(1, 1)).committed(20),
            node(2, log(1, 1)).committed(5),
        ],
    ));
    assert!(r.is_ok());
    let r = checker.check(&snapshot(
        3,
        vec![
            node(1, log(1, 1)).committed(20),
            node(2, log(1, 1)).committed(8),
        ],
    ));
    assert!(r.is_ok());
}

/// Commit goes down while the node is running.
///
/// | step | node 1             |
/// |------|--------------------|
/// | 1    | commit 20, inc 0   |
/// | 2    | commit 15, inc 0   |
///
/// Expected: step 1 `Ok`, step 2 `Err`.
///
/// Catches: an implementation that never compares commit indexes.
#[test]
fn test_monotonic_commit_goes_down_while_running_fails() {
    let mut checker = MonotonicCommit::default();
    let r = checker.check(&snapshot(1, vec![node(1, log(1, 1)).committed(20)]));
    assert!(r.is_ok());
    let r = checker.check(&snapshot(2, vec![node(1, log(1, 1)).committed(15)]));
    let err = r.unwrap_err();
    assert!(err.contains("node 1"), "{err}");
}

/// Commit goes down across a restart.
///
/// | step | node 1             |
/// |------|--------------------|
/// | 1    | commit 20, inc 0   |
/// | 2    | commit 15, inc 1   |
///
/// The commit index is not saved. The restarted node starts again from its last applied index
/// (15 here) and learns the rest from the leader. Expected: both steps `Ok`.
///
/// Catches: an implementation that ignores `incarnation` and forbids any decrease.
#[test]
fn test_monotonic_commit_goes_down_after_restart_passes() {
    let mut checker = MonotonicCommit::default();
    let r = checker.check(&snapshot(1, vec![node(1, log(1, 1)).committed(20)]));
    assert!(r.is_ok());
    let r = checker.check(&snapshot(
        2,
        vec![node(1, log(1, 1)).committed(15).incarnation(1)],
    ));
    assert!(r.is_ok());
}

/// After a restart, the new value is the one to compare with.
///
/// | step | node 1             |
/// |------|--------------------|
/// | 1    | commit 20, inc 0   |
/// | 2    | commit 15, inc 1   |
/// | 3    | commit 18, inc 1   |
/// | 4    | commit 16, inc 1   |
///
/// Expected: steps 1 to 3 `Ok`, step 4 `Err`: no restart between steps 3 and 4.
///
/// Catches: an implementation that excuses a node forever once it has restarted, or that writes
/// its memory only the first time it sees a node (it would still compare with step 1's inc 0).
#[test]
fn test_monotonic_commit_goes_down_after_restart_then_again_fails() {
    let mut checker = MonotonicCommit::default();
    let r = checker.check(&snapshot(1, vec![node(1, log(1, 1)).committed(20)]));
    assert!(r.is_ok());
    let r = checker.check(&snapshot(
        2,
        vec![node(1, log(1, 1)).committed(15).incarnation(1)],
    ));
    assert!(r.is_ok());
    let r = checker.check(&snapshot(
        3,
        vec![node(1, log(1, 1)).committed(18).incarnation(1)],
    ));
    assert!(r.is_ok());
    let r = checker.check(&snapshot(
        4,
        vec![node(1, log(1, 1)).committed(16).incarnation(1)],
    ));
    let err = r.unwrap_err();
    assert!(err.contains("node 1"), "{err}");
}

/// A node missing from a snapshot is compared with the last time it was seen.
///
/// | step | node 1                 |
/// |------|------------------------|
/// | 1    | commit 20, inc 0       |
/// | 2    | (not in the snapshot)  |
/// | 3    | commit 15, inc 0       |
///
/// Expected: steps 1 and 2 `Ok`, step 3 `Err`.
///
/// Catches: an implementation that forgets a node when it is absent from a snapshot.
#[test]
fn test_monotonic_commit_node_absent_then_down_fails() {
    let mut checker = MonotonicCommit::default();
    let r = checker.check(&snapshot(1, vec![node(1, log(1, 1)).committed(20)]));
    assert!(r.is_ok());
    let r = checker.check(&snapshot(2, vec![]));
    assert!(r.is_ok());
    let r = checker.check(&snapshot(3, vec![node(1, log(1, 1)).committed(15)]));
    let err = r.unwrap_err();
    assert!(err.contains("node 1"), "{err}");
}
