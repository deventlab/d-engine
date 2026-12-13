//! Tests for the driver loop.
//!
//! | Test | Setup                              | Expect                                              |
//! |------|------------------------------------|-----------------------------------------------------|
//! | 1    | 3 voters, no loss, seed 42         | all three agree on one leader; messages went through |
//! | 2    | 3 voters, no loss, seed 42, twice  | both runs take the same steps to the same leader     |
//! | 3    | 3 voters, no loss, seed 42         | the driver's handles show the leader's term and no-op |

use crate::driver::SimCluster;
use crate::driver::Step;

const MAX_STEPS: usize = 50_000;

fn cluster_dir(name: &str) -> std::path::PathBuf {
    std::env::temp_dir().join(format!("d-engine-dst-{}-{name}", std::process::id()))
}

/// Catches: a cluster on the simulated network that never agrees on a leader, for example
/// because replies never reach the candidate, heartbeats never reach followers, or simulated
/// time never moves; and nodes that elect a leader without the simulated network.
#[tokio::test(start_paused = true)]
async fn test_driver_three_voters_without_loss_elect_one_leader() {
    let mut cluster = SimCluster::start(42, 3, 0.0, cluster_dir("elect")).await;

    let mut agreed = None;
    for _ in 0..MAX_STEPS {
        cluster.step().await;
        let leaders = cluster.leaders();
        if leaders[0].is_some() && leaders.iter().all(|l| *l == leaders[0]) {
            agreed = leaders[0];
            break;
        }
    }
    let messages = cluster.trace().iter().filter(|s| matches!(s, Step::Message(_))).count();
    let steps = cluster.trace().len();
    cluster.stop().await;

    let leader = agreed.unwrap_or_else(|| panic!("no agreed leader within {MAX_STEPS} steps"));
    assert!((1..=3).contains(&leader.leader_id));
    assert!(
        messages > 0,
        "the election went through the simulated network"
    );
    println!(
        "leader {} in term {} after {steps} steps",
        leader.leader_id, leader.term
    );
}

/// Runs a cluster until all nodes agree on a leader; returns the steps taken and the leader.
async fn run_to_leader(
    seed: u64,
    name: &str,
) -> (Vec<Step>, Option<d_engine_server::LeaderInfo>) {
    let mut cluster = SimCluster::start(seed, 3, 0.0, cluster_dir(name)).await;
    let mut agreed = None;
    for _ in 0..MAX_STEPS {
        cluster.step().await;
        let leaders = cluster.leaders();
        if leaders[0].is_some() && leaders.iter().all(|l| *l == leaders[0]) {
            agreed = leaders[0];
            break;
        }
    }
    let trace = cluster.trace().to_vec();
    cluster.stop().await;
    (trace, agreed)
}

/// Catches: anything in a run that the seed does not decide, such as a timeout drawn from an
/// unseeded generator or an order taken from a hash map. A failing seed must replay exactly.
#[tokio::test(start_paused = true)]
async fn test_driver_same_seed_twice_takes_the_same_steps() {
    let (first_trace, first_leader) = run_to_leader(42, "replay-a").await;
    let (second_trace, second_leader) = run_to_leader(42, "replay-b").await;

    let diverged = first_trace.iter().zip(&second_trace).position(|(a, b)| a != b);
    assert_eq!(
        diverged,
        None,
        "runs diverged at step {diverged:?}: {:?} vs {:?}",
        diverged.map(|i| first_trace[i]),
        diverged.map(|i| second_trace[i]),
    );
    assert_eq!(first_trace.len(), second_trace.len());
    assert_eq!(first_leader, second_leader);
}

/// Catches: handles that are not the storage and state machine the node runs on, for example a
/// copy made before the node started. The new leader saves its term and appends a no-op entry
/// in that term; both must show up through the driver's handles.
#[tokio::test(start_paused = true)]
async fn test_driver_handles_show_what_the_leader_wrote() {
    use d_engine_core::StateMachine;
    use d_engine_core::StorageEngine;

    let mut cluster = SimCluster::start(42, 3, 0.0, cluster_dir("handles")).await;
    let mut agreed = None;
    for _ in 0..MAX_STEPS {
        cluster.step().await;
        let leaders = cluster.leaders();
        if leaders[0].is_some() && leaders.iter().all(|l| *l == leaders[0]) {
            agreed = leaders[0];
            break;
        }
    }
    let leader = agreed.unwrap_or_else(|| panic!("no agreed leader within {MAX_STEPS} steps"));
    // Let the leader apply its no-op.
    for _ in 0..1_000 {
        if cluster.state_machine(leader.leader_id).last_applied().index > 0 {
            break;
        }
        cluster.step().await;
    }

    let storage = cluster.storage(leader.leader_id);
    let hard_state = storage.load_hard_state().unwrap().expect("the leader saved its term");
    let log = storage.log();
    let applied = cluster.state_machine(leader.leader_id).last_applied();
    cluster.stop().await;

    assert_eq!(hard_state.current_term, leader.term);
    assert!(
        log.values().any(|entry| entry.term == leader.term),
        "no entry in the leader's term"
    );
    assert_eq!(
        applied.term, leader.term,
        "the leader applied its own no-op"
    );
}
