//! Tests for check 3, Log matching (P0-3). The Raft paper text behind it is in
//! `log_matching.rs`.
//!
//! Each test builds a snapshot by hand. At least one test must expect `Err`, so the check is
//! proven able to fail.

use crate::check::Check;
use crate::checks::LogMatching;
use crate::snapshot::{ClusterSnapshot, LogEntryView, NodeView};

fn entry(
    index: u64,
    term: u64,
    payload_digest: u64,
) -> LogEntryView {
    LogEntryView {
        index,
        term,
        payload_digest,
    }
}

/// Entries 1..=`last` in `term`; the digest is derived from index and term.
fn log(
    last: u64,
    term: u64,
) -> Vec<LogEntryView> {
    (1..=last).map(|i| entry(i, term, i * 1000 + term)).collect()
}

/// `log` followed by `extra`.
fn log_then(
    mut log: Vec<LogEntryView>,
    extra: &[LogEntryView],
) -> Vec<LogEntryView> {
    log.extend_from_slice(extra);
    log
}

/// A node holding `log`. Only the log matters to this check.
fn node(
    node_id: u32,
    log: Vec<LogEntryView>,
) -> NodeView {
    NodeView {
        node_id,
        incarnation: 0,
        is_leader: false,
        current_term: log.last().map_or(0, |e| e.term),
        voted_for: None,
        durable_log: log.clone(),
        log,
        commit_index: 0,
        applied_index: 0,
        sm_digest: 0,
    }
}

fn snapshot(nodes: Vec<NodeView>) -> ClusterSnapshot {
    ClusterSnapshot { step: 1, nodes }
}

/// Healthy cluster, node 3 lagging. A shorter log that is a prefix of the others is not a mismatch.
#[test]
fn test_log_matching_lagging_prefix_passes() {
    let snap = snapshot(vec![
        node(1, log(5, 1)),
        node(2, log(5, 1)),
        node(3, log(3, 1)),
    ]);
    assert!(LogMatching.check(&snap).is_ok());
}

/// Same index, same term, different content: a leader overwrote its own entry (P1-7). A check
/// that compares terms only, or only the entries before the agreeing index, misses it.
#[test]
fn test_log_matching_same_term_other_content_fails() {
    let mut other = log(5, 1);
    other[4] = entry(5, 1, 9999);
    let snap = snapshot(vec![node(1, log(5, 1)), node(2, other), node(3, log(5, 1))]);
    let err = LogMatching.check(&snap).unwrap_err();
    assert!(err.contains("differ at index 5"), "{err}");
}

/// Two nodes agree on their first entries, then each holds one more entry at the same index
/// but from different terms: two short-lived leaders each wrote one entry that never
/// committed. Expected: `Ok`.
/// A check that requires equal logs, instead of equal prefixes up to an agreeing term, fails here.
#[test]
fn test_log_matching_divergent_tail_in_other_terms_passes() {
    let snap = snapshot(vec![
        node(1, log_then(log(1, 1), &[entry(2, 2, 4002)])),
        node(2, log_then(log(1, 1), &[entry(2, 3, 4003)])),
    ]);
    assert!(LogMatching.check(&snap).is_ok());
}

/// Two nodes hold the same term at their last index, but an earlier entry differs in term.
/// Expected: `Err` naming the earlier index.
/// A check that compares only the entry at the agreeing index misses this.
#[test]
fn test_log_matching_earlier_entry_differs_fails() {
    let snap = snapshot(vec![
        node(
            1,
            log_then(log(1, 1), &[entry(2, 2, 4002), entry(3, 3, 4003)]),
        ),
        node(
            2,
            log_then(log(1, 1), &[entry(2, 3, 4003), entry(3, 3, 4003)]),
        ),
    ]);
    let err = LogMatching.check(&snap).unwrap_err();
    assert!(
        err.contains("nodes 1 and 2 agree on the term at index 3, but differ at index 2"),
        "{err}"
    );
}

/// Tests the checker, not a new Raft rule: it must compare every pair of nodes, not only each
/// node against the first one in `ClusterSnapshot::nodes`. Story: node 1 is a lagging follower
/// holding only the first two entries, which match both other nodes. Nodes 2 and 3 hold the
/// same term at their last index but differ at an earlier index. Comparing 1 with 2 and 1 with
/// 3 finds nothing; only comparing 2 with 3 does. Expected: `Err` naming nodes 2 and 3.
#[test]
fn test_log_matching_conflict_between_later_nodes_fails() {
    let snap = snapshot(vec![
        node(1, log(2, 1)),
        node(
            2,
            log_then(log(1, 1), &[entry(2, 2, 4003), entry(3, 3, 4003)]),
        ),
        node(
            3,
            log_then(log(1, 1), &[entry(2, 3, 4003), entry(3, 3, 4003)]),
        ),
    ]);
    let err = LogMatching.check(&snap).unwrap_err();
    assert!(
        err.contains("nodes 2 and 3 agree on the term at index 3, but differ at index 2"),
        "{err}"
    );
}
