//! Tests for the driver loop.
//!
//! | Test | Setup                              | Expect                                              |
//! |------|------------------------------------|-----------------------------------------------------|
//! | 1    | 3 voters, no loss, seed 42         | all three agree on one leader; messages went through |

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
