//! Tests for the driver loop.
//!
//! | Test | Setup                              | Expect                                              |
//! |------|------------------------------------|-----------------------------------------------------|
//! | 1    | 3 voters, no loss, seed 42         | all three agree on one leader; messages went through |
//! | 2    | 3 voters, loss drawn per seed, seeds 1 to 5, twice | both runs take the same steps, heal and settle included, to the same leaders |
//! | 3    | 3 voters, no loss, seed 42         | the driver's handles show the leader's term and no-op |
//! | 4    | 3 voters, loss drawn per seed, [`seeds`] | no seed breaks a rule or panics in 20,000 steps |
//! | 5    | a task panics between two steps    | the next step reports the panic, once               |
//! | 6    | seeds 1 to 20, each started twice  | each seed draws one client timeout in 10 to 2000 ms, not tied to its loss rate |
//! | 7    | seed 42, no loss, then node 1 applies its writes again | `check_acked` reports writes applied twice |
//! | 8    | seeds 1 to 5, 1,050 lossy steps, then heal | `settle` ends on a step that rechecks every committed entry |
//!
//! Every step in these tests also runs every check (see `SimCluster::step`); a broken rule fails
//! the test.

use rand::Rng;
use rand::SeedableRng;
use rand_chacha::ChaCha8Rng;

use crate::check::FULL_CHECK_EVERY;
use crate::driver::SimCluster;
use crate::driver::Step;

const MAX_STEPS: usize = 50_000;

/// The highest share of messages a run loses. Across 800 runs, bugs showed at every rate from
/// 0 to 30%, more often at higher rates; rates above 30% are untested.
const MAX_LOSS_RATE: f64 = 0.3;

/// How many seeds a run covers when `DST_SEEDS` is not set.
const DEFAULT_SEED_COUNT: u64 = 100;

fn loss_rate(seed: u64) -> f64 {
    ChaCha8Rng::seed_from_u64(seed).random_range(0.0..=MAX_LOSS_RATE)
}

/// The seeds this run covers, one simulated run each: `DST_SEED_START` and the `DST_SEEDS - 1`
/// seeds after it. Without either variable the run covers seeds 1 to 100, the same on every run.
/// The nightly job sets both, so each night tries seeds no earlier night has tried.
///
/// # Panics
/// If a variable is set but is not a `u64`: a typo must not quietly fall back to the default.
fn seeds() -> std::ops::Range<u64> {
    let start = env_u64("DST_SEED_START").unwrap_or(1);
    let count = env_u64("DST_SEEDS").unwrap_or(DEFAULT_SEED_COUNT);
    start..start.checked_add(count).expect("the seed range fits in u64")
}

/// The variable `name` as a `u64`, or `None` if it is not set.
fn env_u64(name: &str) -> Option<u64> {
    match std::env::var(name) {
        Ok(value) => {
            Some(value.parse().unwrap_or_else(|e| panic!("{name}={value:?} is not a u64: {e}")))
        }
        Err(std::env::VarError::NotPresent) => None,
        Err(e) => panic!("{name} is not valid unicode: {e}"),
    }
}

fn cluster_dir(name: &str) -> std::path::PathBuf {
    std::env::temp_dir().join(format!("d-engine-dst-{}-{name}", std::process::id()))
}

/// Runs one step and fails the test if the cluster breaks any check. Panics with `{}` rather
/// than `unwrap()`, which would print the error with `{:?}` and put every broken rule on one line.
async fn step(cluster: &mut SimCluster) {
    if let Err(e) = cluster.step().await {
        panic!("{e}");
    }
}

/// Stops the cluster and fails the test if a node did not stop cleanly.
async fn stop(cluster: SimCluster) {
    if let Err(e) = cluster.stop().await {
        panic!("{e}");
    }
}

/// Catches: a cluster on the simulated network that never agrees on a leader, for example
/// because replies never reach the candidate, heartbeats never reach followers, or simulated
/// time never moves; and nodes that elect a leader without the simulated network.
#[tokio::test(start_paused = true)]
async fn test_driver_three_voters_without_loss_elect_one_leader() {
    let mut cluster = SimCluster::start(42, 3, 0.0, cluster_dir("elect")).await;

    let mut agreed = None;
    for _ in 0..MAX_STEPS {
        step(&mut cluster).await;
        let leaders = cluster.leaders();
        if leaders[0].is_some() && leaders.iter().all(|l| *l == leaders[0]) {
            agreed = leaders[0];
            break;
        }
    }
    let messages = cluster.trace().iter().filter(|s| matches!(s, Step::Message(_))).count();
    let steps = cluster.trace().len();
    stop(cluster).await;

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

/// Seeds [`test_driver_same_seed_twice_takes_the_same_steps`] runs twice each.
const REPLAY_SEEDS: std::ops::RangeInclusive<u64> = 1..=5;

/// Runs `seed` as [`test_driver_lossy_seeds_break_no_rule`] does: its own loss rate for
/// [`STEPS_PER_SEED`] steps, then heal and settle; returns the steps taken and the leader each
/// node sees at the end.
async fn run_lossy(
    seed: u64,
    name: &str,
) -> (Vec<Step>, Vec<Option<d_engine_server::LeaderInfo>>) {
    let mut cluster = SimCluster::start(seed, 3, loss_rate(seed), cluster_dir(name)).await;
    for _ in 0..STEPS_PER_SEED {
        step(&mut cluster).await;
    }
    cluster.heal().await;
    cluster.settle().await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
    cluster.check_acked().await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
    let trace = cluster.trace().to_vec();
    let leaders = cluster.leaders();
    stop(cluster).await;
    (trace, leaders)
}

/// Catches: anything in a run that the seed does not decide, such as a timeout drawn from an
/// unseeded generator or an order taken from a hash map. A failing seed must replay exactly, so
/// each seed runs as [`test_driver_lossy_seeds_break_no_rule`] runs it: with its own loss rate,
/// for every step.
#[tokio::test(start_paused = true)]
async fn test_driver_same_seed_twice_takes_the_same_steps() {
    for seed in REPLAY_SEEDS {
        let (first_trace, first_leaders) = run_lossy(seed, &format!("replay-{seed}-a")).await;
        let (second_trace, second_leaders) = run_lossy(seed, &format!("replay-{seed}-b")).await;

        let diverged = first_trace.iter().zip(&second_trace).position(|(a, b)| a != b);
        assert_eq!(
            diverged,
            None,
            "seed {seed}: runs diverged at step {diverged:?}: {:?} vs {:?}",
            diverged.map(|i| first_trace[i]),
            diverged.map(|i| second_trace[i]),
        );
        assert_eq!(first_trace.len(), second_trace.len(), "seed {seed}");
        assert_eq!(first_leaders, second_leaders, "seed {seed}");
    }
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
        step(&mut cluster).await;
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
        step(&mut cluster).await;
    }

    let storage = cluster.storage(leader.leader_id);
    let hard_state = storage.load_hard_state().unwrap().expect("the leader saved its term");
    let log = storage.log();
    let applied = cluster.state_machine(leader.leader_id).last_applied();
    stop(cluster).await;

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

/// How many steps each seed runs in [`test_driver_lossy_seeds_break_no_rule`].
const STEPS_PER_SEED: usize = 20_000;

/// Catches: any rule broken at any step, on any of many seeds that each lose their own share of
/// messages; for example a follower that rewrites the vote it cast once it hears from the winner
/// of a split vote. One seed rarely finds such a bug, so the test runs every seed in [`seeds`],
/// keeps going after a failure, and reports every failed seed at the end.
///
/// A seed decides the whole run, its loss rate included. To replay a failed seed alone, run
/// this test with `DST_SEED_START=<seed> DST_SEEDS=1`.
#[tokio::test(start_paused = true)]
async fn test_driver_lossy_seeds_break_no_rule() {
    let seeds = seeds();
    println!("seeds {seeds:?}");
    let mut failures = Vec::new();
    let mut acked = 0;
    for seed in seeds.clone() {
        let loss = loss_rate(seed);
        let mut cluster =
            SimCluster::start(seed, 3, loss, cluster_dir(&format!("lossy-{seed}"))).await;
        let mut failure = None;
        for _ in 0..STEPS_PER_SEED {
            if let Err(e) = cluster.step().await {
                failure = Some(e);
                break;
            }
        }

        if failure.is_none() {
            cluster.heal().await;
            failure = cluster.settle().await.err();
        }
        if failure.is_none() {
            failure = cluster.check_acked().await.err();
        }

        acked += cluster.acked_count();
        // A node that panicked also fails to stop: report the step that saw the panic, once.
        let stopped = cluster.stop().await;
        if let Some(e) = failure.or(stopped.err()) {
            failures.push(format!("seed {seed} (loss {loss:.3}): {e}"));
        }
    }
    if !failures.is_empty() {
        panic!(
            "{} of {} seeds failed:\n{}",
            failures.len(),
            seeds.end - seeds.start,
            failures.join("\n")
        );
    }
    // With no acknowledged write, `check_acked` has nothing to check and passes on any run.
    assert!(acked > 0, "no write was acknowledged on seeds {seeds:?}");
}

/// Catches: a panic in a task that the run does not notice. A node's Raft loop runs in a spawned
/// task, and a panicking task just stops, which breaks no rule; the step must report the panic.
#[tokio::test(start_paused = true)]
async fn test_driver_step_after_a_task_panics_reports_it() {
    let mut cluster = SimCluster::start(42, 3, 0.0, cluster_dir("panic")).await;
    step(&mut cluster).await;

    let _ = tokio::spawn(async { panic!("injected panic") }).await;
    let reported = cluster.step().await;
    let next = cluster.step().await;
    stop(cluster).await;

    let e = reported.expect_err("the step after the panic fails");
    assert!(e.starts_with("step 2: "), "{e}");
    assert!(e.contains("injected panic"), "{e}");
    assert_eq!(next, Ok(()), "a panic is reported once");
}

/// Catches: a client timeout that the seed does not decide, one outside 10 to 2000 ms, or one tied
/// to the loss rate. Both come from the seed: drawn from the same stream they rise and fall
/// together, and a seed with a high loss rate and a short timeout never runs.
#[tokio::test(start_paused = true)]
async fn test_driver_client_timeout_from_seed_is_independent_of_loss_rate() {
    let mut by_loss = Vec::new();
    for seed in 1..=20 {
        let first =
            SimCluster::start(seed, 3, 0.0, cluster_dir(&format!("timeout-{seed}-a"))).await;
        let second =
            SimCluster::start(seed, 3, 0.0, cluster_dir(&format!("timeout-{seed}-b"))).await;
        let timeout = first.client_timeout();
        let again = second.client_timeout();
        stop(first).await;
        stop(second).await;

        assert_eq!(
            timeout, again,
            "seed {seed}: the same seed drew two timeouts"
        );
        assert!(
            (10..=2000).contains(&timeout.as_millis()),
            "seed {seed}: {timeout:?}"
        );
        by_loss.push((loss_rate(seed), timeout));
    }
    by_loss.sort_by(|a, b| a.0.total_cmp(&b.0));
    assert!(
        by_loss.windows(2).any(|w| w[1].1 < w[0].1),
        "the timeout rises with the loss rate on every seed: {by_loss:?}"
    );
}

/// Catches: a `check_acked` that does not read what the nodes applied, and so passes whatever
/// they hold. After a clean run, node 1 applies every write it holds a second time, at new
/// indexes; every acknowledged write is then on node 1 twice and must be reported.
#[tokio::test(start_paused = true)]
async fn test_driver_check_acked_reports_a_write_applied_twice() {
    use bytes::Bytes;
    use d_engine_core::ApplyEntry;
    use d_engine_core::Command;
    use d_engine_core::StateMachine;

    let mut cluster = SimCluster::start(42, 3, 0.0, cluster_dir("acked-twice")).await;
    for _ in 0..5_000 {
        step(&mut cluster).await;
    }
    cluster.heal().await;
    cluster.settle().await.unwrap();
    cluster.check_acked().await.unwrap();

    let sm = cluster.state_machine(1);
    let last = sm.last_applied();
    let again: Vec<ApplyEntry> = (last.index + 1..)
        .zip(sm.positions().into_values())
        .map(|(index, key)| ApplyEntry {
            index,
            term: last.term,
            command: Command::Insert {
                key,
                value: Bytes::from_static(b"again"),
            },
        })
        .collect();
    assert!(!again.is_empty(), "seed 42 applied no write");
    sm.apply_chunk(&again).await.unwrap();

    let result = cluster.check_acked().await;
    stop(cluster).await;
    let err = result.expect_err("a write applied twice is reported");
    assert!(err.contains("applied 2 times on node 1"), "{err}");
}

/// Catches: `settle` returning on a step that only checked newly committed entries, so a
/// committed entry that lost its quorum near the end is never rechecked. Each run stops its
/// faults off a full-check step, so `settle` has to walk on to the next one.
#[tokio::test(start_paused = true)]
async fn test_driver_settle_ends_on_a_full_check_step() {
    for seed in REPLAY_SEEDS {
        let mut cluster = SimCluster::start(
            seed,
            3,
            loss_rate(seed),
            cluster_dir(&format!("settle-{seed}")),
        )
        .await;
        for _ in 0..1_050 {
            step(&mut cluster).await;
        }
        cluster.heal().await;
        cluster.settle().await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        let steps = cluster.trace().len() as u64;
        stop(cluster).await;
        assert_eq!(
            steps % FULL_CHECK_EVERY,
            0,
            "seed {seed}: settle ended at step {steps}"
        );
    }
}

/// Catches: a `check_acked` that checks where each write is but not the value it holds. After a
/// clean run, node 2 overwrites one acknowledged write with another value, in place, as a bug
/// that corrupts data would; the check must report the value.
#[tokio::test(start_paused = true)]
async fn test_driver_check_acked_reports_a_changed_value() {
    use bytes::Bytes;
    use d_engine_core::ApplyEntry;
    use d_engine_core::BatchOp;
    use d_engine_core::Command;
    use d_engine_core::StateMachine;

    let mut cluster = SimCluster::start(42, 3, 0.0, cluster_dir("changed-value")).await;
    for _ in 0..5_000 {
        step(&mut cluster).await;
    }
    cluster.heal().await;
    cluster.settle().await.unwrap();
    cluster.check_acked().await.unwrap();

    let sm = cluster.state_machine(2);
    let last = sm.last_applied();
    let key = sm.positions().into_values().next().expect("seed 42 applied a write");
    // A batch insert changes the value without recording a new position for the key.
    let change = ApplyEntry {
        index: last.index + 1,
        term: last.term,
        command: Command::Batch {
            ops: vec![BatchOp::Insert {
                key,
                value: Bytes::from_static(b"changed"),
            }],
        },
    };
    sm.apply_chunk(&[change]).await.unwrap();

    let result = cluster.check_acked().await;
    stop(cluster).await;
    let err = result.expect_err("a changed value is reported");
    assert!(err.contains(r#"node 2 holds Some(b"changed")"#), "{err}");
}
