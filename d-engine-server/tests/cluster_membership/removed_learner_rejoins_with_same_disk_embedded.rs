//! A learner removed from the cluster restarts on the same disk, joins again under the same
//! id, and catches up (Embedded mode).

#![cfg(feature = "rocksdb")]

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use d_engine_server::DefaultEmbeddedEngine;
use d_engine_server::RocksDBStateMachine;
use d_engine_server::StateMachine;
use d_engine_server::open_rocksdb;
use serial_test::serial;
use tracing::info;

use crate::common::SharedStateMachine;
use crate::common::get_available_ports;

const LEARNER: u32 = 4;
const WRITES_BEFORE_REMOVAL: u64 = 20;
const WRITES_WHILE_REMOVED: u64 = 20;
const WAIT: Duration = Duration::from_secs(30);

/// TOML config for one node of a cluster of voters 1..=3 and learner 4.
///
/// A learner that has caught up waits to be promoted. Promoting a single learner would leave
/// the cluster with an even number of voters, so the leader never promotes it alone; after
/// `stale_learner_threshold` it removes the learner instead. A short threshold turns that into
/// the removal this test needs.
fn node_toml(
    node_id: u32,
    ports: &[u16],
) -> String {
    let mut cluster = String::new();
    for id in 1u32..=3 {
        cluster.push_str(&format!(
            "    {{ id = {id}, name = 'n{id}', address = '127.0.0.1:{}', role = 1, status = 3 }},\n",
            ports[id as usize - 1]
        ));
    }
    if node_id == LEARNER {
        // Learner (role 4) that may be promoted once it has caught up (status 1).
        cluster.push_str(&format!(
            "    {{ id = {LEARNER}, name = 'n{LEARNER}', address = '127.0.0.1:{}', role = 4, status = 1 }},\n",
            ports[LEARNER as usize - 1]
        ));
    }
    format!(
        r#"
[cluster]
node_id = {node_id}
listen_address = '127.0.0.1:{}'
initial_cluster = [
{cluster}]

[raft]
general_raft_timeout_duration_in_ms = 5000
learner_check_throttle_ms = 200

[raft.election]
election_timeout_min = 300
election_timeout_max = 3000

[raft.membership.promotion]
stale_learner_threshold = {{ secs = 2, nanos = 0 }}
"#,
        ports[node_id as usize - 1],
    )
}

async fn start_node(
    node_id: u32,
    ports: &[u16],
    dir: &Path,
) -> Result<(DefaultEmbeddedEngine, Arc<RocksDBStateMachine>), Box<dyn std::error::Error>> {
    let config_path = dir.join(format!("node{node_id}.toml"));
    tokio::fs::write(&config_path, node_toml(node_id, ports)).await?;
    let db_path = dir.join(format!("node{node_id}/db"));
    tokio::fs::create_dir_all(&db_path).await?;
    let (storage, sm) = open_rocksdb(&db_path)?;
    let sm = Arc::new(sm);
    let engine = DefaultEmbeddedEngine::start_custom(
        &db_path,
        Arc::new(storage),
        SharedStateMachine::new(Arc::clone(&sm)),
        Some(config_path.to_str().unwrap()),
    )
    .await?;
    Ok((engine, sm))
}

/// Polls `condition` every 100ms until it holds; panics with `what` after `WAIT`.
async fn wait_for(
    what: &str,
    mut condition: impl FnMut() -> bool,
) {
    let held = tokio::time::timeout(WAIT, async {
        while !condition() {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await;
    assert!(held.is_ok(), "timed out waiting: {what}");
}

/// A learner that was removed from the cluster restarts on the disk it had, joins again under
/// the same id, and catches up with what was written while it was out.
///
/// Story: a node leaves the cluster and later comes back with the same id and its old data, for
/// example after maintenance. The leader must treat it as a fresh peer: forget what it knew
/// about the node before the removal (replication state, un-ACKed requests, a snapshot push in
/// flight) and find out again, by probing, how far the node's own log goes. If the leader
/// still trusted its old view, it could send the node nothing and the node would never catch
/// up.
///
/// The removal comes from the one path that removes a node today: a learner that waits too
/// long to be promoted.
///
/// # What this proves
/// - The removed learner leaves the membership.
/// - Restarted on its old disk, it still has the data it had before the removal.
/// - It joins again under the same id and receives the writes made while it was out.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn test_removed_learner_rejoins_with_same_disk_and_catches_up()
-> Result<(), Box<dyn std::error::Error>> {
    let temp_dir = tempfile::tempdir()?;
    let dir = temp_dir.path();

    let mut port_guard = get_available_ports(4).await;
    port_guard.release_listeners();
    let ports = port_guard.as_slice();

    // 1. Start the 3 voters and write a first batch.
    let mut voters = Vec::new();
    for node_id in 1u32..=3 {
        voters.push(start_node(node_id, ports, dir).await?);
    }
    let leader_id = voters[0].0.wait_ready(Duration::from_secs(15)).await?.leader_id;
    let (leader, leader_sm) = voters
        .iter()
        .find(|(engine, _)| engine.node_id() == leader_id)
        .map(|(engine, sm)| (engine, Arc::clone(sm)))
        .expect("the leader is a voter");
    let client = leader.client().clone();
    let membership = leader.watch_membership();

    for i in 0..WRITES_BEFORE_REMOVAL {
        client.put(format!("before_{i}"), format!("value_{i}")).await?;
    }

    // 2. The learner joins and catches up.
    let (learner, learner_sm) = start_node(LEARNER, ports, dir).await?;
    let target = leader_sm.last_applied().index;
    wait_for("the learner joins and catches up", || {
        membership.borrow().learners.contains(&LEARNER) && learner_sm.last_applied().index >= target
    })
    .await;
    info!("Learner {LEARNER} joined and caught up to index {target}");

    // 3. It cannot be promoted alone, so the leader removes it.
    wait_for("the leader removes the learner", || {
        let m = membership.borrow();
        !m.learners.contains(&LEARNER) && !m.members.contains(&LEARNER)
    })
    .await;
    let applied_at_removal = learner_sm.last_applied().index;
    info!("Learner {LEARNER} removed; it had applied up to index {applied_at_removal}");

    // 4. Stop it and keep writing while it is out.
    learner.stop().await?;
    drop(learner);
    drop(learner_sm);
    for i in 0..WRITES_WHILE_REMOVED {
        client.put(format!("while_removed_{i}"), format!("value_{i}")).await?;
    }
    let target = leader_sm.last_applied().index;

    // 5. Restart it on the same disk: it joins again under the same id.
    let (learner, learner_sm) = start_node(LEARNER, ports, dir).await?;
    assert!(
        learner_sm.last_applied().index >= applied_at_removal,
        "the old disk must still hold what the learner had applied before the removal"
    );
    wait_for("the learner joins again and catches up", || {
        learner_sm.last_applied().index >= target
    })
    .await;

    for (key, value) in [
        ("before_0".to_string(), "value_0".to_string()),
        (
            format!("while_removed_{}", WRITES_WHILE_REMOVED - 1),
            format!("value_{}", WRITES_WHILE_REMOVED - 1),
        ),
    ] {
        assert_eq!(
            learner_sm.get(key.as_bytes())?.as_deref(),
            Some(value.as_bytes()),
            "the learner that joined again must hold {key}"
        );
    }

    learner.stop().await?;
    for (engine, _) in &voters {
        engine.stop().await?;
    }
    Ok(())
}
