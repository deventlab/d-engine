//! Tests for check 6, Term and vote never go backwards (P1-1 + P1-3). The Raft paper text behind
//! it is in `monotonic_term_vote.rs`.
//!
//! Each test feeds one checker several snapshots in order, built with the helpers in
//! `test_utils.rs`. Only node 1 is in the snapshots: this check compares each node only with its
//! own past. A cell reads `t5, voted 2`: in term 5, voted for node 2. `no vote` means `voted_for`
//! is `None`.
//!
//! Every test names the wrong implementation it is there to catch (R6): if that implementation
//! would still pass the test, the test proves nothing and must be changed.

use crate::check::Check;
use crate::checks::MonotonicTermVote;
use crate::checks::test_utils::{NodeViewExt, log, node, snapshot};

/// The normal life of a node: it votes, the term goes up, it votes again for someone else.
///
/// | step | node 1                 |
/// |------|------------------------|
/// | 1    | t5, no vote            |
/// | 2    | t5, voted 2            |
/// | 3    | t6, voted 3            |
///
/// Expected: every step `Ok`. A first vote in a term is legal, and a new term starts a new vote.
///
/// Catches: an implementation that forbids any change of `voted_for`, ignoring that the term went
/// up (step 3), or that treats a first vote as a change (step 2).
#[test]
fn test_monotonic_term_vote_vote_then_new_term_passes() {
    let mut checker = MonotonicTermVote::default();
    let snap = snapshot(1, vec![node(1, log(1, 1)).term(5)]);
    assert!(checker.check(&snap).is_ok());
    let snap = snapshot(2, vec![node(1, log(1, 1)).term(5).voted(2)]);
    assert!(checker.check(&snap).is_ok());
    let snap = snapshot(3, vec![node(1, log(1, 1)).term(6).voted(3)]);
    assert!(checker.check(&snap).is_ok());
}

/// The term goes down while the node is running.
///
/// | step | node 1        |
/// |------|---------------|
/// | 1    | t6, no vote   |
/// | 2    | t5, no vote   |
///
/// Expected: step 1 `Ok`, step 2 `Err`.
///
/// Catches: an implementation that never compares terms.
#[test]
fn test_monotonic_term_vote_term_goes_down_fails() {
    let mut checker = MonotonicTermVote::default();
    let snap = snapshot(1, vec![node(1, log(1, 1)).term(6)]);
    assert!(checker.check(&snap).is_ok());
    let snap = snapshot(2, vec![node(1, log(1, 1)).term(5)]);
    let err = checker.check(&snap).unwrap_err();
    assert!(err.contains("node 1"), "{err}");
}

/// The vote changes to another candidate in the same term.
///
/// | step | node 1         |
/// |------|----------------|
/// | 1    | t5, no vote    |
/// | 2    | t5, voted 2    |
/// | 3    | t5, voted 3    |
///
/// Expected: steps 1 and 2 `Ok`, step 3 `Err`. Node 1 has now voted twice in term 5; nodes 2 and
/// 3 could both win it.
///
/// Catches: an implementation that only checks the term. It also catches an implementation that
/// writes its memory only the first time it sees a node: that memory still says "no vote" at
/// step 3, so the change from 2 to 3 goes unseen.
#[test]
fn test_monotonic_term_vote_vote_changes_same_term_fails() {
    let mut checker = MonotonicTermVote::default();
    let snap = snapshot(1, vec![node(1, log(1, 1)).term(5)]);
    assert!(checker.check(&snap).is_ok());
    let snap = snapshot(2, vec![node(1, log(1, 1)).term(5).voted(2)]);
    assert!(checker.check(&snap).is_ok());
    let snap = snapshot(3, vec![node(1, log(1, 1)).term(5).voted(3)]);
    let err = checker.check(&snap).unwrap_err();
    assert!(err.contains("node 1"), "{err}");
}

/// The vote disappears in the same term.
///
/// | step | node 1         |
/// |------|----------------|
/// | 1    | t5, voted 2    |
/// | 2    | t5, no vote    |
///
/// Expected: step 1 `Ok`, step 2 `Err`. With no vote recorded, node 1 is free to vote for node 3
/// in term 5.
///
/// Catches: an implementation that compares votes only when both are `Some`.
#[test]
fn test_monotonic_term_vote_vote_forgotten_same_term_fails() {
    let mut checker = MonotonicTermVote::default();
    let snap = snapshot(1, vec![node(1, log(1, 1)).term(5).voted(2)]);
    assert!(checker.check(&snap).is_ok());
    let snap = snapshot(2, vec![node(1, log(1, 1)).term(5)]);
    let err = checker.check(&snap).unwrap_err();
    assert!(err.contains("node 1"), "{err}");
}

/// The term goes down across a restart.
///
/// | step | node 1                                |
/// |------|---------------------------------------|
/// | 1    | t6, no vote                           |
/// | 2    | t5, no vote, restarted (incarnation 1)|
///
/// Expected: step 1 `Ok`, step 2 `Err`. The term is saved before the node answers, so a restart
/// must bring back term 6.
///
/// Catches: an implementation that excuses a restart, or clears or keys its memory by
/// incarnation, when comparing terms.
#[test]
fn test_monotonic_term_vote_term_goes_down_after_restart_fails() {
    let mut checker = MonotonicTermVote::default();
    let snap = snapshot(1, vec![node(1, log(1, 1)).term(6)]);
    assert!(checker.check(&snap).is_ok());
    let snap = snapshot(2, vec![node(1, log(1, 1)).term(5).incarnation(1)]);
    let err = checker.check(&snap).unwrap_err();
    assert!(err.contains("node 1"), "{err}");
}

/// The vote is forgotten across a restart, in the same term.
///
/// | step | node 1                                |
/// |------|---------------------------------------|
/// | 1    | t5, voted 2                           |
/// | 2    | t5, no vote, restarted (incarnation 1)|
///
/// Expected: step 1 `Ok`, step 2 `Err`. This is the classic persistence bug: the vote was not
/// saved, and after the restart node 1 can vote for node 3 in term 5.
///
/// Catches: an implementation that excuses a restart, or clears or keys its memory by
/// incarnation, when comparing votes.
#[test]
fn test_monotonic_term_vote_vote_forgotten_after_restart_fails() {
    let mut checker = MonotonicTermVote::default();
    let snap = snapshot(1, vec![node(1, log(1, 1)).term(5).voted(2)]);
    assert!(checker.check(&snap).is_ok());
    let snap = snapshot(2, vec![node(1, log(1, 1)).term(5).incarnation(1)]);
    let err = checker.check(&snap).unwrap_err();
    assert!(err.contains("node 1"), "{err}");
}

/// A node missing from a snapshot is compared with the last time it was seen.
///
/// | step | node 1                 |
/// |------|------------------------|
/// | 1    | t6, voted 2            |
/// | 2    | (not in the snapshot)  |
/// | 3    | t5, no vote            |
///
/// Expected: steps 1 and 2 `Ok`, step 3 `Err`.
///
/// Catches: an implementation that forgets a node when it is absent from a snapshot.
#[test]
fn test_monotonic_term_vote_node_absent_then_term_down_fails() {
    let mut checker = MonotonicTermVote::default();
    let snap = snapshot(1, vec![node(1, log(1, 1)).term(6).voted(2)]);
    assert!(checker.check(&snap).is_ok());
    let snap = snapshot(2, vec![]);
    assert!(checker.check(&snap).is_ok());
    let snap = snapshot(3, vec![node(1, log(1, 1)).term(5)]);
    let err = checker.check(&snap).unwrap_err();
    assert!(err.contains("node 1"), "{err}");
}
