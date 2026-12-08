//! Tests for check 5, Election safety (P1-2). The Raft paper text behind it is in
//! `election_safety.rs`.
//!
//! Each test builds snapshots by hand with the helpers in `test_utils.rs`. This check has memory,
//! so most tests feed one checker several snapshots in order. Logs are written as `index(term)`.
//!
//! Every test names the wrong implementation it is there to catch (R6): if that implementation
//! would still pass the test, the test proves nothing and must be changed.

use crate::check::Check;
use crate::checks::ElectionSafety;
use crate::checks::test_utils::{NodeViewExt, log, node, snapshot};

/// The normal life of a cluster: one leader per term, leaders change over time.
///
/// | step | node 1         | node 2         | node 3 |
/// |------|----------------|----------------|--------|
/// | 1    | **leader t2**  | t2             | t2     |
/// | 2    | **leader t2**  | t2             | t2     |
/// | 3    | t3             | **leader t3**  | t3     |
///
/// Expected: every step `Ok`.
///
/// Catches: an implementation that counts leader claims instead of distinct nodes, and so reports
/// node 1 at step 2 as a second leader of term 2.
#[test]
fn test_election_safety_one_leader_per_term_across_steps_passes() {
    let mut check = ElectionSafety::default();
    let snap = snapshot(
        1,
        vec![
            node(1, log(1, 1)).term(2).leader(),
            node(2, log(1, 1)).term(2),
            node(3, log(1, 1)).term(2),
        ],
    );
    assert!(check.check(&snap).is_ok());
    let snap = snapshot(
        2,
        vec![
            node(1, log(1, 1)).term(2).leader(),
            node(2, log(1, 1)).term(2),
            node(3, log(1, 1)).term(2),
        ],
    );
    assert!(check.check(&snap).is_ok());
    let snap = snapshot(
        3,
        vec![
            node(1, log(1, 1)).term(3),
            node(2, log(1, 1)).term(3).leader(),
            node(3, log(1, 1)).term(3),
        ],
    );
    assert!(check.check(&snap).is_ok());
}

/// Two different nodes claim the same term in the same snapshot.
///
/// | step | node 1         | node 2         | node 3 |
/// |------|----------------|----------------|--------|
/// | 1    | **leader t2**  | **leader t2**  | t2     |
///
/// Expected: step 1 `Err`. In a correct cluster this cannot happen: each of them would need votes
/// from a majority of 3, and node 3 can vote only once in term 2.
///
/// Catches: an implementation that never compares two nodes in the same snapshot.
#[test]
fn test_election_safety_two_leaders_same_term_same_step_fails() {
    let mut check = ElectionSafety::default();
    let snap = snapshot(
        1,
        vec![
            node(1, log(1, 1)).term(2).leader(),
            node(2, log(1, 1)).term(2).leader(),
            node(3, log(1, 1)).term(2),
        ],
    );
    let err = check.check(&snap).unwrap_err();
    assert!(err.contains("term 2"), "{err}");
}

/// Two different nodes claim the same term, but never in the same snapshot.
///
/// | step | node 1         | node 2         | node 3 |
/// |------|----------------|----------------|--------|
/// | 1    | **leader t2**  | t2             | t2     |
/// | 2    | t2             | **leader t2**  | t2     |
///
/// Node 1 stepped down without the term changing, then node 2 claims term 2. Expected: step 1
/// `Ok`, step 2 `Err`.
///
/// Catches: an implementation without memory, which looks at each snapshot alone and sees only one
/// leader in each.
#[test]
fn test_election_safety_two_leaders_same_term_different_steps_fails() {
    let mut check = ElectionSafety::default();
    let snap = snapshot(
        1,
        vec![
            node(1, log(1, 1)).term(2).leader(),
            node(2, log(1, 1)).term(2),
            node(3, log(1, 1)).term(2),
        ],
    );
    assert!(check.check(&snap).is_ok());
    let snap = snapshot(
        2,
        vec![
            node(1, log(1, 1)).term(2),
            node(2, log(1, 1)).term(2).leader(),
            node(3, log(1, 1)).term(2),
        ],
    );
    let err = check.check(&snap).unwrap_err();
    assert!(err.contains("term 2"), "{err}");
}

/// An old leader cut off by a partition still claims its old term while a new leader leads a
/// later term.
///
/// | step | node 1        | node 2         | node 3 |
/// |------|---------------|----------------|--------|
/// | 1    | **leader t2** | t2             | t2     |
/// | 2    | **leader t2** | **leader t3**  | t3     |
///
/// Expected: both steps `Ok`. Two leaders at the same moment is legal when their terms differ.
///
/// Catches: an implementation that checks "at most one leader at a time" instead of "at most one
/// leader per term".
#[test]
fn test_election_safety_stale_leader_of_older_term_passes() {
    let mut check = ElectionSafety::default();
    let snap = snapshot(
        1,
        vec![
            node(1, log(1, 1)).term(2).leader(),
            node(2, log(1, 1)).term(2),
            node(3, log(1, 1)).term(2),
        ],
    );
    assert!(check.check(&snap).is_ok());
    let snap = snapshot(
        2,
        vec![
            node(1, log(1, 1)).term(2).leader(),
            node(2, log(1, 1)).term(3).leader(),
            node(3, log(1, 1)).term(3),
        ],
    );
    assert!(check.check(&snap).is_ok());
}

/// The memory must survive a restart.
///
/// | step | node 1                            | node 2         | node 3 |
/// |------|-----------------------------------|----------------|--------|
/// | 1    | **leader t2**                     | t2             | t2     |
/// | 2    | t2, restarted (incarnation 1)     | **leader t2**  | t2     |
///
/// Node 1 restarted and is a follower; node 2 then claims term 2, which node 1 already led.
/// Expected: step 1 `Ok`, step 2 `Err`.
///
/// Catches: an implementation that clears or keys its memory by incarnation, and so forgets that
/// term 2 already had a leader once node 1 restarts.
#[test]
fn test_election_safety_second_leader_after_restart_fails() {
    let mut check = ElectionSafety::default();
    let snap = snapshot(
        1,
        vec![
            node(1, log(1, 1)).term(2).leader(),
            node(2, log(1, 1)).term(2),
            node(3, log(1, 1)).term(2),
        ],
    );
    assert!(check.check(&snap).is_ok());
    let snap = snapshot(
        2,
        vec![
            node(1, log(1, 1)).term(2).incarnation(1),
            node(2, log(1, 1)).term(2).leader(),
            node(3, log(1, 1)).term(2),
        ],
    );
    let err = check.check(&snap).unwrap_err();
    assert!(err.contains("term 2"), "{err}");
}
