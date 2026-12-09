//! Tests for check 7, State machine safety (P1-4). The Raft paper text behind it is in
//! `state_machine_safety.rs`.
//!
//! Each test feeds one checker one or more snapshots in order, built with the helpers in
//! `test_utils.rs`. A cell reads `applied 20 (d=7)`: the node has applied up to index 20 and its
//! state machine digest is 7. Think of the digest as "the stock is 7 items" after applying 20
//! entries. Logs and terms do not matter to this check and are left at their defaults.
//!
//! Every test names the wrong implementation it is there to catch (R6): if that implementation
//! would still pass the test, the test proves nothing and must be changed.

use crate::check::Check;
use crate::checks::StateMachineSafety;
use crate::checks::test_utils::{NodeViewExt, log, node, snapshot};

/// Normal life: nodes apply at different speeds; whoever reaches an index has the same data there.
///
/// | step | node 1             | node 2             | node 3             |
/// |------|--------------------|--------------------|--------------------|
/// | 1    | applied 20 (d=7)   | applied 15 (d=4)   | applied 15 (d=4)   |
/// | 2    | applied 25 (d=9)   | applied 20 (d=7)   | applied 15 (d=4)   |
///
/// Expected: both steps `Ok`.
///
/// Catches: an implementation that compares digests of nodes at different applied indexes (step
/// 1: 7 against 4), or that expects one node's digest never to change (node 1: 7 then 9).
#[test]
fn test_state_machine_safety_same_index_same_digest_passes() {
    let mut checker = StateMachineSafety::default();
    let r = checker.check(&snapshot(
        1,
        vec![
            node(1, log(1, 1)).applied(20, 7),
            node(2, log(1, 1)).applied(15, 4),
            node(3, log(1, 1)).applied(15, 4),
        ],
    ));

    assert!(r.is_ok());
    let r = checker.check(&snapshot(
        2,
        vec![
            node(1, log(1, 1)).applied(25, 9),
            node(2, log(1, 1)).applied(20, 7),
            node(3, log(1, 1)).applied(15, 4),
        ],
    ));

    assert!(r.is_ok());
}

/// Two nodes at the same applied index hold different data, in the same snapshot.
///
/// | step | node 1             | node 2             | node 3             |
/// |------|--------------------|--------------------|--------------------|
/// | 1    | applied 20 (d=7)   | applied 20 (d=8)   | applied 15 (d=4)   |
///
/// Expected: step 1 `Err`. The stock is 7 on node 1 and 8 on node 2 after the same 20 entries.
///
/// Catches: an implementation that never compares two nodes in the same snapshot.
#[test]
fn test_state_machine_safety_different_digest_same_step_fails() {
    let mut checker = StateMachineSafety::default();
    let r = checker.check(&snapshot(
        1,
        vec![
            node(1, log(1, 1)).applied(20, 7),
            node(2, log(1, 1)).applied(20, 8),
            node(3, log(1, 1)).applied(15, 4),
        ],
    ));

    let err = r.unwrap_err();
    assert!(err.contains("applied 20"), "{err}");
}

/// Two nodes reach the same applied index at different steps, with different data.
///
/// | step | node 1             | node 2             | node 3             |
/// |------|--------------------|--------------------|--------------------|
/// | 1    | applied 20 (d=7)   | applied 15 (d=4)   | applied 15 (d=4)   |
/// | 2    | applied 25 (d=9)   | applied 20 (d=8)   | applied 15 (d=4)   |
///
/// Expected: step 1 `Ok`, step 2 `Err`. At step 2 node 1 has moved on to 25, so no snapshot ever
/// holds both nodes at 20.
///
/// Catches: an implementation without memory, which looks at each snapshot alone.
#[test]
fn test_state_machine_safety_different_digest_different_steps_fails() {
    let mut checker = StateMachineSafety::default();
    let r = checker.check(&snapshot(
        1,
        vec![
            node(1, log(1, 1)).applied(20, 7),
            node(2, log(1, 1)).applied(15, 4),
            node(3, log(1, 1)).applied(15, 4),
        ],
    ));
    assert!(r.is_ok());

    let r = checker.check(&snapshot(
        2,
        vec![
            node(1, log(1, 1)).applied(25, 9),
            node(2, log(1, 1)).applied(20, 8),
            node(3, log(1, 1)).applied(15, 4),
        ],
    ));

    let err = r.unwrap_err();
    assert!(err.contains("applied 20"), "{err}");
}

/// The same node reaches an applied index again after a restart, with different data.
///
/// | step | node 1                                   | node 2             | node 3           |
/// |------|------------------------------------------|--------------------|------------------|
/// | 1    | applied 20 (d=7)                         | applied 15 (d=4)   | applied 15 (d=4) |
/// | 2    | applied 15 (d=4), restarted (incarn. 1)  | applied 15 (d=4)   | applied 15 (d=4) |
/// | 3    | applied 20 (d=8), incarnation 1          | applied 15 (d=4)   | applied 15 (d=4) |
///
/// Going back to 15 after a power loss is legal (check 8 looks at that). Applying 16..=20 again
/// must give the same data as the first time. Expected: steps 1 and 2 `Ok`, step 3 `Err`.
///
/// Catches: an implementation that clears its memory on a restart or keys it by incarnation, and
/// so forgets what node 1 had at 20 before the restart.
#[test]
fn test_state_machine_safety_different_digest_after_restart_fails() {
    let mut checker = StateMachineSafety::default();
    let r = checker.check(&snapshot(
        1,
        vec![
            node(1, log(1, 1)).applied(20, 7),
            node(2, log(1, 1)).applied(15, 4),
            node(3, log(1, 1)).applied(15, 4),
        ],
    ));
    assert!(r.is_ok());
    let r = checker.check(&snapshot(
        2,
        vec![
            node(1, log(1, 1)).applied(15, 4).incarnation(1),
            node(2, log(1, 1)).applied(15, 4),
            node(3, log(1, 1)).applied(15, 4),
        ],
    ));
    assert!(r.is_ok());
    let r = checker.check(&snapshot(
        3,
        vec![
            node(1, log(1, 1)).applied(20, 8).incarnation(1),
            node(2, log(1, 1)).applied(15, 4),
            node(3, log(1, 1)).applied(15, 4),
        ],
    ));
    let err = r.unwrap_err();
    assert!(err.contains("applied 20"), "{err}");
}
