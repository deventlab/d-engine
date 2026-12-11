//! Tests for `AllChecks`: every check is there, each lives for the whole run, and a failure names
//! the check that found it. What each check enforces is tested in its own `*_test.rs`; these tests
//! only test how the checks are put together.
//!
//! Every test names the wrong implementation it is there to catch (R6): if that implementation
//! would still pass the test, the test proves nothing and must be changed.

use crate::all_checks::AllChecks;
use crate::test_utils::{NodeViewExt, log, node, snapshot};

/// All 11 checks are there, in the order of their numbers.
///
/// Expected: `names()` is exactly
/// "committed on quorum", "committed entries never change", "log matching",
/// "leader completeness", "election safety", "term and vote never go backwards",
/// "state machine safety", "applied never goes backwards while running",
/// "commit never goes backwards while running", "leader append-only", "state ordering".
///
/// Catches: a check that was written and tested but never added to the list, so it never runs.
#[test]
fn test_all_checks_has_every_check_in_order() {
    let checker = AllChecks::default();
    assert!(checker.names().iter().eq(&vec![
        "committed on quorum",
        "committed entries never change",
        "log matching",
        "leader completeness",
        "election safety",
        "term and vote never go backwards",
        "state machine safety",
        "applied never goes backwards while running",
        "commit never goes backwards while running",
        "leader append-only",
        "state ordering",
    ]));
}

/// Normal life over several steps: a leader is elected, writes, commits and applies.
///
/// | step | node 1 (leader t1)                      | node 2 (follower t1)                    |
/// |------|-----------------------------------------|-----------------------------------------|
/// | 1    | log 1..=5, commit 0                     | log empty                               |
/// | 2    | log 1..=5, commit 5, applied 5          | log 1..=5, commit 0                     |
/// | 3    | log 1..=8, commit 5, applied 5          | log 1..=5, commit 5, applied 5          |
///
/// Expected: every step `Ok`. Give both nodes the same applied digest at 5.
///
/// Catches: an implementation that fails a valid run, for example by building a check wrongly.
#[test]
fn test_all_checks_valid_run_passes() {
    let mut checker = AllChecks::default();
    let snap = snapshot(
        1,
        vec![
            node(1, log(5, 1)).committed(0).leader().term(1),
            node(2, vec![]).term(1),
        ],
    );
    assert!(checker.check(&snap).is_ok());
    let snap = snapshot(
        2,
        vec![
            node(1, log(5, 1)).committed(5).applied(5, 0).leader().term(1),
            node(2, log(5, 1)).term(1),
        ],
    );
    assert!(checker.check(&snap).is_ok());
    let snap = snapshot(
        3,
        vec![
            node(1, log(8, 1)).committed(5).applied(5, 0).leader().term(1),
            node(2, log(5, 1)).committed(5).applied(5, 0).term(1),
        ],
    );
    assert!(checker.check(&snap).is_ok());
}

/// A violation that only shows across two steps is still found.
///
/// | step | node 1                 |
/// |------|------------------------|
/// | 1    | follower t6, log 1..=5 |
/// | 2    | follower t5, log 1..=5 |
///
/// Expected: step 1 `Ok`, step 2 `Err`. The error names "term and vote never go backwards".
///
/// Catches: an implementation that builds the checks again at every step: check 6 would forget
/// term 6 and see nothing wrong at step 2. Also catches an error that does not name the check.
#[test]
fn test_all_checks_keeps_memory_across_steps_fails() {
    let mut checker = AllChecks::default();
    let snap = snapshot(1, vec![node(1, log(5, 1)).term(6)]);
    assert!(checker.check(&snap).is_ok());
    let snap = snapshot(2, vec![node(1, log(5, 1)).term(5)]);
    let err = checker.check(&snap).unwrap_err();
    assert!(err.contains("term and vote never go backwards"), "{err}");
}

/// Two checks fail at the same step.
///
/// | step | node 1                                     |
/// |------|--------------------------------------------|
/// | 1    | follower t6, log 1..=5                     |
/// | 2    | follower t5, log 1..=5, applied 6 commit 5 |
///
/// Step 2 breaks check 6 (term 6 -> 5) and check 11 (applied 6 > commit 5).
///
/// Expected: step 1 `Ok`, step 2 `Err` naming both "term and vote never go backwards" and
/// "state ordering".
///
/// Catches: an implementation that stops at the first failing check and never runs the rest.
#[test]
fn test_all_checks_two_checks_fail_at_one_step_fails() {
    let mut checker = AllChecks::default();
    let snap = snapshot(1, vec![node(1, log(5, 1)).term(6)]);
    assert!(checker.check(&snap).is_ok());
    let snap = snapshot(
        2,
        vec![node(1, log(5, 1)).term(5).applied(6, 0).committed(5)],
    );
    let err = checker.check(&snap).unwrap_err();
    assert!(err.contains("term and vote never go backwards"), "{err}");
    assert!(err.contains("state ordering"), "{err}");
}
