//! Tests for check 1, Committed on quorum (P0-1). The Raft paper text behind it is in
//! `committed_on_quorum.rs`.
//!
//! Each test builds a snapshot by hand. At least one test must expect `Err`, so the check is
//! proven able to fail.

use crate::check::Check;
use crate::checks::CommittedOnQuorum;
use crate::checks::test_utils::{NodeViewExt, log, node, snapshot};

/// Healthy cluster: everything committed is fsynced everywhere.
#[test]
fn test_committed_on_quorum_all_fsynced_passes() {
    let snap = snapshot(
        1,
        vec![
            node(1, log(11, 1)).durable(log(11, 1)).committed(11),
            node(2, log(11, 1)).durable(log(11, 1)).committed(11),
            node(3, log(11, 1)).durable(log(11, 1)).committed(11),
        ],
    );
    assert!(CommittedOnQuorum.check(&snap).is_ok());
}

/// Entries 6..=11 are committed and fsynced on nodes 1 and 2 only. Node 3 lags at 5. Two of three
/// is a majority, so this is a legal commit and the check must not raise a false alarm. A check
/// that wrongly requires every node to hold the entry fails here.
#[test]
fn test_committed_on_quorum_fsynced_on_majority_only_passes() {
    let snap = snapshot(
        1,
        vec![
            node(1, log(11, 1)).durable(log(11, 1)).committed(11),
            node(2, log(11, 1)).durable(log(11, 1)).committed(11),
            node(3, log(5, 1)).durable(log(5, 1)).committed(5),
        ],
    );
    assert!(CommittedOnQuorum.check(&snap).is_ok());
}

/// Node 1 commits entry 6 while it is fsynced only on node 2: node 1 holds it but has not fsynced
/// it, and node 3 does not hold it. One of three is not a majority, so a power loss on node 2
/// would lose a committed entry. A check that counts entries in `log` instead of `durable_log`
/// would see two copies and miss this.
#[test]
fn test_committed_on_quorum_entry_fsynced_on_minority_fails() {
    let snap = snapshot(
        1,
        vec![
            node(1, log(6, 1)).durable(log(5, 1)).committed(6),
            node(2, log(11, 1)).durable(log(11, 1)).committed(11),
            node(3, log(5, 1)).durable(log(5, 1)).committed(5),
        ],
    );
    let err = CommittedOnQuorum.check(&snap).unwrap_err();
    assert!(err.contains("index 6"), "{err}");
}
