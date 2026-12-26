//! Tests for check 10, Leader append-only (P1-7). The Raft paper text behind it is in
//! `leader_append_only.rs`.
//!
//! Each test feeds one checker several snapshots in order, built with the helpers in
//! `test_utils.rs`. Logs are written as `index(term)`, for example `1..=10(5), 11(6)`. An entry
//! with other content at the same index and term is marked with a star: `11(6)*`. Build it with
//! `entry(11, 6, <another digest>)` and `log_then`.
//!
//! Every test names the wrong implementation it is there to catch (R6): if that implementation
//! would still pass the test, the test proves nothing and must be changed.

use crate::check::Check;
use crate::checks::LeaderAppendOnly;
use crate::test_utils::{NodeViewExt, entry, log, log_then, node, snapshot};

/// Normal life: the leader appends at the end; a follower's log is cut back by the leader.
///
/// | step | node 1 (leader t6)       | node 2 (follower t6)     |
/// |------|--------------------------|--------------------------|
/// | 1    | 1..=10(5)                | 1..=10(5), 11(5)         |
/// | 2    | 1..=10(5), 11(6), 12(6)  | 1..=10(5), 11(6)         |
///
/// Expected: both steps `Ok`. Node 2 replaced its entry 11, which is legal for a follower.
///
/// Catches: an implementation that forbids the leader's log from growing, or that also compares
/// followers (node 2's entry 11 changed).
#[test]
fn test_leader_append_only_append_at_end_passes() {
    let mut checker = LeaderAppendOnly::default();
    let snap = snapshot(
        1,
        vec![
            node(1, log(10, 5)).term(6).leader(),
            node(2, log(11, 5)).term(6),
        ],
    );
    assert!(checker.check(&snap).is_ok());
    let snap = snapshot(
        2,
        vec![
            node(1, log_then(log(10, 5), &[entry(11, 6, 0), entry(12, 6, 0)]))
                .term(6)
                .leader(),
            node(2, log_then(log(10, 5), &[entry(11, 6, 0)])).term(6),
        ],
    );
    assert!(checker.check(&snap).is_ok());
}

/// The leader overwrites one of its own entries in the same term.
///
/// | step | node 1 (leader t6)       |
/// |------|--------------------------|
/// | 1    | 1..=10(5), 11(6)         |
/// | 2    | 1..=10(5), 11(6)*        |
///
/// Expected: step 1 `Ok`, step 2 `Err`. Entry 11 keeps its index and term but its content
/// changed: a follower that got the old entry 11 now disagrees with one that gets the new one.
///
/// Catches: an implementation that compares only the length of the log, or only index and term.
#[test]
fn test_leader_append_only_overwrites_entry_fails() {
    let mut checker = LeaderAppendOnly::default();
    let snap = snapshot(
        1,
        vec![node(1, log_then(log(10, 5), &[entry(11, 6, 0)])).term(6).leader()],
    );
    assert!(checker.check(&snap).is_ok());
    let snap = snapshot(
        2,
        vec![node(1, log_then(log(10, 5), &[entry(11, 6, 1)])).term(6).leader()],
    );
    let err = checker.check(&snap).unwrap_err();
    assert!(err.contains("changed entry 11"), "{err}");
    assert!(err.contains("now (term 6, digest 1)"), "{err}");
}

/// The leader deletes entries at the end of its own log in the same term.
///
/// | step | node 1 (leader t6)       |
/// |------|--------------------------|
/// | 1    | 1..=10(5), 11(6), 12(6)  |
/// | 2    | 1..=10(5), 11(6)         |
///
/// Expected: step 1 `Ok`, step 2 `Err`. Entry 12 disappeared.
///
/// Catches: an implementation that compares only the entries both logs have, and so never notices
/// a shorter log.
#[test]
fn test_leader_append_only_deletes_last_entry_fails() {
    let mut checker = LeaderAppendOnly::default();
    let snap = snapshot(
        1,
        vec![
            node(1, log_then(log(10, 5), &[entry(11, 6, 0), entry(12, 6, 0)]))
                .term(6)
                .leader(),
        ],
    );
    assert!(checker.check(&snap).is_ok());
    let snap = snapshot(
        2,
        vec![node(1, log_then(log(10, 5), &[entry(11, 6, 0)])).term(6).leader()],
    );
    let err = checker.check(&snap).unwrap_err();
    assert!(err.contains("changed entry 12"), "{err}");
    assert!(err.contains("now gone"), "{err}");
}

/// A former leader's log is cut back after it steps down, then it leads a new term.
///
/// | step | node 1                                    |
/// |------|-------------------------------------------|
/// | 1    | leader t6: 1..=10(5), 11(6), 12(6)        |
/// | 2    | follower t7: 1..=10(5), 11(7)             |
/// | 3    | leader t8: 1..=10(5), 11(7), 12(8)        |
///
/// Its entries 11(6) and 12(6) were never committed; the leader of term 7 replaced them. Expected:
/// every step `Ok`.
///
/// Catches: an implementation that keys its memory by node only, and so compares node 1 as
/// leader of term 8 with what it held as leader of term 6.
#[test]
fn test_leader_append_only_new_term_after_cut_back_passes() {
    let mut checker = LeaderAppendOnly::default();
    let snap = snapshot(
        1,
        vec![
            node(1, log_then(log(10, 5), &[entry(11, 6, 0), entry(12, 6, 0)]))
                .term(6)
                .leader(),
        ],
    );
    assert!(checker.check(&snap).is_ok());
    let snap = snapshot(
        2,
        vec![node(1, log_then(log(10, 5), &[entry(11, 7, 0)])).term(7)],
    );
    assert!(checker.check(&snap).is_ok());
    let snap = snapshot(
        3,
        vec![
            node(1, log_then(log(10, 5), &[entry(11, 7, 0), entry(12, 8, 0)]))
                .term(8)
                .leader(),
        ],
    );
    assert!(checker.check(&snap).is_ok());
}

/// The memory is updated at every step the node leads.
///
/// | step | node 1 (leader t6)       |
/// |------|--------------------------|
/// | 1    | 1..=10(5)                |
/// | 2    | 1..=10(5), 11(6)         |
/// | 3    | 1..=10(5), 11(6)*        |
///
/// Expected: steps 1 and 2 `Ok`, step 3 `Err`. Entry 11 first appeared at step 2.
///
/// Catches: an implementation that writes its memory only the first time a node leads a term: it
/// would still compare with step 1, which has no entry 11.
#[test]
fn test_leader_append_only_overwrites_entry_added_later_fails() {
    let mut checker = LeaderAppendOnly::default();
    let snap = snapshot(1, vec![node(1, log(10, 5)).term(6).leader()]);
    assert!(checker.check(&snap).is_ok());
    let snap = snapshot(
        2,
        vec![node(1, log_then(log(10, 5), &[entry(11, 6, 0)])).term(6).leader()],
    );
    assert!(checker.check(&snap).is_ok());
    let snap = snapshot(
        3,
        vec![node(1, log_then(log(10, 5), &[entry(11, 6, 1)])).term(6).leader()],
    );
    let err = checker.check(&snap).unwrap_err();
    assert!(err.contains("changed entry 11"), "{err}");
}
