//! Tests for check 8, Applied never goes backwards while running (P1-6). The text behind it is in
//! `monotonic_applied.rs`.
//!
//! Each test feeds one checker several snapshots in order, built with the helpers in
//! `test_utils.rs`. A cell reads `applied 20, inc 0`: the node has applied up to index 20 and has
//! restarted 0 times. The digest does not matter to this check; pass any value to `.applied`.
//!
//! Every test names the wrong implementation it is there to catch (R6): if that implementation
//! would still pass the test, the test proves nothing and must be changed.

use crate::check::Check;
use crate::checks::MonotonicApplied;
use crate::checks::test_utils::{NodeViewExt, log, node, snapshot};

/// Normal life: nodes apply at different speeds, and sometimes apply nothing between two steps.
///
/// | step | node 1              | node 2              |
/// |------|---------------------|---------------------|
/// | 1    | applied 10, inc 0   | applied 5, inc 0    |
/// | 2    | applied 20, inc 0   | applied 5, inc 0    |
/// | 3    | applied 20, inc 0   | applied 8, inc 0    |
///
/// Expected: every step `Ok`.
///
/// Catches: an implementation that requires applied to grow at every step (node 1 at step 3,
/// node 2 at step 2), or that compares a node with other nodes (node 2 is always behind node 1).
#[test]
fn test_monotonic_applied_grows_or_stays_passes() {
    let mut checker = MonotonicApplied::default();
    let r = checker.check(&snapshot(
        1,
        vec![
            node(1, log(1, 1)).applied(10, 1),
            node(2, log(1, 1)).applied(5, 1),
        ],
    ));
    assert!(r.is_ok());
    let r = checker.check(&snapshot(
        2,
        vec![
            node(1, log(1, 1)).applied(20, 1),
            node(2, log(1, 1)).applied(5, 1),
        ],
    ));
    assert!(r.is_ok());
    let r = checker.check(&snapshot(
        3,
        vec![
            node(1, log(1, 1)).applied(20, 1),
            node(2, log(1, 1)).applied(8, 1),
        ],
    ));
    assert!(r.is_ok());
}

/// Applied goes down while the node is running.
///
/// | step | node 1              |
/// |------|---------------------|
/// | 1    | applied 20, inc 0   |
/// | 2    | applied 15, inc 0   |
///
/// Expected: step 1 `Ok`, step 2 `Err`. Entries 16 to 20 would be applied a second time.
///
/// Catches: an implementation that never compares applied indexes.
#[test]
fn test_monotonic_applied_goes_down_while_running_fails() {
    let mut checker = MonotonicApplied::default();
    let r = checker.check(&snapshot(1, vec![node(1, log(1, 1)).applied(20, 1)]));
    assert!(r.is_ok());
    let r = checker.check(&snapshot(2, vec![node(1, log(1, 1)).applied(15, 1)]));
    let err = r.unwrap_err();
    assert!(err.contains("node 1"), "{err}");
}

/// Applied goes down across a restart.
///
/// | step | node 1              |
/// |------|---------------------|
/// | 1    | applied 20, inc 0   |
/// | 2    | applied 15, inc 1   |
///
/// Entries 16 to 20 were applied but not yet saved when the power went off; the node applies them
/// again. Expected: both steps `Ok`.
///
/// Catches: an implementation that ignores `incarnation` and forbids any decrease.
#[test]
fn test_monotonic_applied_goes_down_after_restart_passes() {
    let mut checker = MonotonicApplied::default();
    let r = checker.check(&snapshot(1, vec![node(1, log(1, 1)).applied(20, 1)]));
    assert!(r.is_ok());
    let r = checker.check(&snapshot(
        2,
        vec![node(1, log(1, 1)).applied(15, 1).incarnation(1)],
    ));
    assert!(r.is_ok());
}

/// After a restart, the new value is the one to compare with.
///
/// | step | node 1              |
/// |------|---------------------|
/// | 1    | applied 20, inc 0   |
/// | 2    | applied 15, inc 1   |
/// | 3    | applied 18, inc 1   |
/// | 4    | applied 16, inc 1   |
///
/// Expected: steps 1 to 3 `Ok`, step 4 `Err`: no restart between steps 3 and 4.
///
/// Catches: an implementation that excuses a node forever once it has restarted, or that writes
/// its memory only the first time it sees a node (it would still compare with step 1's inc 0).
#[test]
fn test_monotonic_applied_goes_down_after_restart_then_again_fails() {
    let mut checker = MonotonicApplied::default();
    let r = checker.check(&snapshot(1, vec![node(1, log(1, 1)).applied(20, 1)]));
    assert!(r.is_ok());
    let r = checker.check(&snapshot(
        2,
        vec![node(1, log(1, 1)).applied(15, 1).incarnation(1)],
    ));
    assert!(r.is_ok());
    let r = checker.check(&snapshot(
        3,
        vec![node(1, log(1, 1)).applied(18, 1).incarnation(1)],
    ));
    assert!(r.is_ok());
    let r = checker.check(&snapshot(
        4,
        vec![node(1, log(1, 1)).applied(16, 1).incarnation(1)],
    ));
    let err = r.unwrap_err();
    assert!(err.contains("node 1"), "{err}");
}

/// A node missing from a snapshot is compared with the last time it was seen.
///
/// | step | node 1                 |
/// |------|------------------------|
/// | 1    | applied 20, inc 0      |
/// | 2    | (not in the snapshot)  |
/// | 3    | applied 15, inc 0      |
///
/// Expected: steps 1 and 2 `Ok`, step 3 `Err`.
///
/// Catches: an implementation that forgets a node when it is absent from a snapshot.
#[test]
fn test_monotonic_applied_node_absent_then_down_fails() {
    let mut checker = MonotonicApplied::default();
    let r = checker.check(&snapshot(1, vec![node(1, log(1, 1)).applied(20, 1)]));
    assert!(r.is_ok());
    let r = checker.check(&snapshot(2, vec![]));
    assert!(r.is_ok());
    let r = checker.check(&snapshot(3, vec![node(1, log(1, 1)).applied(15, 1)]));
    let err = r.unwrap_err();
    assert!(err.contains("node 1"), "{err}");
}
