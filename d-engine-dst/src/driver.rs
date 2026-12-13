//! The driver loop: one seed, one run. Each step either acts on one network message, or, when
//! the network is idle, lets simulated time pass so a timer can fire.
//!
//! Every node runs on an in-memory storage engine and state machine; the driver keeps a handle
//! to each, so it can read what a node has written and applied.
//!
//! Not here yet:
//! - A snapshot and `AllChecks` after each step. They need a probe of each node's commit index
//!   and role (S6).
//! - Faults other than message loss: crashes, power loss, partitions.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use d_engine_core::RaftNodeConfig;
use d_engine_proto::common::NodeRole;
use d_engine_proto::common::NodeStatus;
use d_engine_proto::server::cluster::NodeMeta;
use d_engine_server::EmbeddedEngine;
use d_engine_server::LeaderInfo;
use rand::SeedableRng;
use rand_chacha::ChaCha8Rng;

use crate::network::MessageInfo;
use crate::network::SimNetwork;
use crate::state_machine::MemStateMachine;
use crate::storage::MemStorageEngine;

/// How far simulated time moves in a step where no message is pending.
const IDLE_TICK: Duration = Duration::from_millis(1);

/// How many times a step yields after a delivery, so the receiving node can handle it before
/// the next step.
const SETTLE_YIELDS: usize = 16;

/// What one step did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Step {
    /// A message was delivered or lost.
    Message(MessageInfo),
    /// Nothing was pending; simulated time moved by [`IDLE_TICK`].
    Idle,
}

/// One node, and the driver's handles to the storage and state machine it runs on.
struct SimNode {
    engine: EmbeddedEngine,
    storage: Arc<MemStorageEngine>,
    state_machine: MemStateMachine,
}

/// A cluster of voters, each an embedded node on one shared [`SimNetwork`].
pub struct SimCluster {
    pub net: SimNetwork,
    nodes: Vec<SimNode>,
    dir: PathBuf,
    rng: ChaCha8Rng,
    trace: Vec<Step>,
}

impl SimCluster {
    /// Starts voters `1..=voters` under `dir`, which must not exist yet. Snapshots are off:
    /// they are not simulated (#502).
    pub async fn start(
        seed: u64,
        voters: u32,
        loss_rate: f64,
        dir: PathBuf,
    ) -> Self {
        assert!(!dir.exists(), "{} already exists", dir.display());
        let net = SimNetwork::with_loss_rate(loss_rate);
        let mut nodes = Vec::new();
        for id in 1..=voters {
            let node_dir = dir.join(format!("node{id}"));
            let storage = Arc::new(MemStorageEngine::new());
            let state_machine = MemStateMachine::new();
            let (engine, inbound) = EmbeddedEngine::start_with_transport(
                &node_dir,
                Arc::clone(&storage),
                state_machine.clone(),
                net.transport(id),
                seed,
                node_config(id, voters),
            )
            .await
            .expect("start node");
            net.register(id, inbound);
            nodes.push(SimNode {
                engine,
                storage,
                state_machine,
            });
        }
        Self {
            net,
            nodes,
            dir,
            rng: ChaCha8Rng::seed_from_u64(seed),
            trace: Vec::new(),
        }
    }

    /// Runs one step and records it.
    pub async fn step(&mut self) -> Step {
        let step = match self.net.deliver_next(&mut self.rng).await {
            Some(message) => {
                for _ in 0..SETTLE_YIELDS {
                    tokio::task::yield_now().await;
                }
                Step::Message(message)
            }
            None => {
                tokio::time::sleep(IDLE_TICK).await;
                Step::Idle
            }
        };
        self.trace.push(step);
        step
    }

    /// Every step run so far, in order.
    pub fn trace(&self) -> &[Step] {
        &self.trace
    }

    /// The leader each node reports, in node id order.
    pub fn leaders(&self) -> Vec<Option<LeaderInfo>> {
        self.nodes.iter().map(|n| n.engine.leader_info()).collect()
    }

    /// The storage engine node `id` runs on.
    pub fn storage(
        &self,
        id: u32,
    ) -> &MemStorageEngine {
        &self.nodes[id as usize - 1].storage
    }

    /// The state machine node `id` runs on.
    pub fn state_machine(
        &self,
        id: u32,
    ) -> &MemStateMachine {
        &self.nodes[id as usize - 1].state_machine
    }

    /// Stops every node and removes the cluster's directory.
    pub async fn stop(self) {
        for node in &self.nodes {
            node.engine.stop().await.expect("stop node");
        }
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn node_config(
    id: u32,
    voters: u32,
) -> RaftNodeConfig {
    let mut config = RaftNodeConfig::new().expect("default config loads");
    config.cluster.node_id = id;
    config.cluster.initial_cluster = (1..=voters)
        .map(|peer| NodeMeta {
            id: peer,
            // Never dialed: every message goes through the simulated network.
            address: format!("127.0.0.1:{}", 1 + peer),
            role: NodeRole::Follower as i32,
            status: NodeStatus::Active as i32,
        })
        .collect();
    config.raft.snapshot.enable = false;
    config
}
