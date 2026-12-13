//! The test-only probe (`Raft::probe`) is how the simulation harness reads a node's commit index
//! and role between two steps, while the Raft loop holds the node. A checker fed a stale or
//! default value reports a violation that never happened, so the probe must be right from the
//! moment the `Raft` is built, and must follow every loop iteration.

use std::sync::Arc;
use std::time::Duration;

use d_engine_proto::common::LogId;
use tokio::sync::watch;
use tokio::time;

use crate::InternalEvent;
use crate::MockStateMachine;
use crate::MockTypeConfig;
use crate::Raft;
use crate::RaftNodeConfig;
use crate::RaftProbe;
use crate::RaftRole;
use crate::raft_role::leader_state::LeaderState;
use crate::test_utils::MockBuilder;
use crate::test_utils::mock_raft_log;

fn leader_role() -> RaftRole<MockTypeConfig> {
    let config = RaftNodeConfig::new()
        .expect("default config loads")
        .validate()
        .expect("default config is valid");
    RaftRole::Leader(Box::new(LeaderState::new(1, Arc::new(config))))
}

/// Polls until `cond` holds or about one second has passed; returns whether it held.
async fn wait_for(
    probe: &RaftProbe,
    cond: impl Fn(&RaftProbe) -> bool,
) -> bool {
    for _ in 0..200 {
        if cond(probe) {
            return true;
        }
        time::sleep(Duration::from_millis(5)).await;
    }
    cond(probe)
}

/// Spawns the loop, wakes it once with `wake`, and returns the shutdown sender and the task.
fn run_and_wake(
    raft: Raft<MockTypeConfig>,
    shutdown_tx: watch::Sender<()>,
    wake: InternalEvent,
) -> (
    watch::Sender<()>,
    tokio::task::JoinHandle<crate::Result<()>>,
) {
    let mut raft = raft;
    let internal_event_tx = raft.internal_event_sender();
    let handle = tokio::spawn(async move { raft.run().await });
    internal_event_tx.send(wake).expect("the loop is running");
    (shutdown_tx, handle)
}

async fn stop(
    shutdown_tx: watch::Sender<()>,
    handle: tokio::task::JoinHandle<crate::Result<()>>,
) {
    shutdown_tx.send(()).expect("the loop is still running");
    time::timeout(Duration::from_secs(2), handle)
        .await
        .expect("run() ends after shutdown")
        .expect("the loop does not panic")
        .expect("the loop ends cleanly");
}

/// After a restart the commit index starts at the state machine's `last_applied`, not 0. If the
/// probe showed 0 until the first event, a checker would see `applied > commit` on the first step.
#[test]
fn test_probe_on_new_raft_reports_restart_commit_index() {
    let mut state_machine = MockStateMachine::new();
    state_machine.expect_last_applied().return_const(LogId { term: 1, index: 7 });
    let (_shutdown_tx, shutdown_rx) = watch::channel(());
    let raft = MockBuilder::new(shutdown_rx)
        .with_state_machine(state_machine)
        .turn_on_election(false)
        .build_raft();

    let probe = raft.probe();

    assert_eq!(
        probe.commit_index(),
        7,
        "commit index restored from last_applied"
    );
    assert!(!probe.is_leader(), "a node restarts as a follower");
}

/// The role is read at construction too, not only after the first loop iteration.
#[test]
fn test_probe_on_new_raft_with_leader_role_reports_leader() {
    let (_shutdown_tx, shutdown_rx) = watch::channel(());
    let raft = MockBuilder::new(shutdown_rx)
        .with_role(leader_role())
        .turn_on_election(false)
        .build_raft();

    assert!(raft.probe().is_leader());
}

/// The loop publishes at the end of each iteration: a commit index that moved before the loop
/// ran is not visible until an iteration ends, then it is.
#[tokio::test]
async fn test_probe_after_loop_iteration_reports_new_commit_index() {
    let mut raft_log = mock_raft_log();
    // Nothing to hand to the state machine: this test is about the commit index only.
    raft_log.expect_get_entries_range().returning(|_| Ok(vec![]));
    let (shutdown_tx, shutdown_rx) = watch::channel(());
    let mut raft = MockBuilder::new(shutdown_rx)
        .with_raft_log(raft_log)
        .turn_on_election(false)
        .build_raft();
    let probe = raft.probe();

    raft.role
        .state_mut()
        .update_commit_index(5)
        .expect("commit index moves forward");
    assert_eq!(
        probe.commit_index(),
        0,
        "the probe is a copy the loop publishes, not a live view of the role"
    );

    let (shutdown_tx, handle) =
        run_and_wake(raft, shutdown_tx, InternalEvent::LeaderDiscovered(2, 1));

    assert!(
        wait_for(&probe, |p| p.commit_index() == 5).await,
        "commit index after one loop iteration: {}",
        probe.commit_index()
    );
    stop(shutdown_tx, handle).await;
}

/// A leader that steps down inside the loop must stop showing as leader: otherwise a checker
/// would count it as a second leader once another node wins the next term.
#[tokio::test]
async fn test_probe_after_loop_iteration_reports_lost_leadership() {
    let (shutdown_tx, shutdown_rx) = watch::channel(());
    let raft = MockBuilder::new(shutdown_rx)
        .with_role(leader_role())
        .turn_on_election(false)
        .build_raft();
    let probe = raft.probe();
    assert!(probe.is_leader());

    let (shutdown_tx, handle) =
        run_and_wake(raft, shutdown_tx, InternalEvent::BecomeFollower(None));

    assert!(
        wait_for(&probe, |p| !p.is_leader()).await,
        "still shown as leader after stepping down"
    );
    stop(shutdown_tx, handle).await;
}
