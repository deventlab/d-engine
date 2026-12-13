//! The driver loop: one seed, one run. Each step either acts on one network message, or, when
//! the network is idle, lets simulated time pass so a timer can fire.
//!
//! Not here yet:
//! - A snapshot and `AllChecks` after each step. They need storage and a state machine the
//!   harness owns, and a probe of each node's commit index and role (S6).
//! - Faults other than message loss: crashes, power loss, partitions.
//! - The same trace for the same seed. The election timeout's random draw (S2) and the order of
//!   the membership map (S5) do not follow the seed yet.

use std::path::PathBuf;
use std::time::Duration;

use d_engine_core::RaftNodeConfig;
use d_engine_proto::common::NodeRole;
use d_engine_proto::common::NodeStatus;
use d_engine_proto::server::cluster::NodeMeta;
use d_engine_server::EmbeddedEngine;
use d_engine_server::FileStateMachine;
use d_engine_server::FileStorageEngine;
use d_engine_server::LeaderInfo;
use rand::SeedableRng;
use rand_chacha::ChaCha8Rng;

use crate::network::MessageInfo;
use crate::network::SimNetwork;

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

/// A cluster of voters, each an embedded node on one shared [`SimNetwork`].
pub struct SimCluster {
    pub net: SimNetwork,
    nodes: Vec<EmbeddedEngine>,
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
            let storage = std::sync::Arc::new(
                FileStorageEngine::new(node_dir.join("storage")).expect("create storage"),
            );
            let state_machine =
                FileStateMachine::new(node_dir.join("sm")).await.expect("create state machine");
            let (engine, inbound) = EmbeddedEngine::start_with_transport(
                &node_dir,
                storage,
                state_machine,
                net.transport(id),
                seed,
                node_config(id, voters),
            )
            .await
            .expect("start node");
            net.register(id, inbound);
            nodes.push(engine);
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
        self.nodes.iter().map(|n| n.leader_info()).collect()
    }

    /// Stops every node and removes the cluster's directory.
    pub async fn stop(self) {
        for node in &self.nodes {
            node.stop().await.expect("stop node");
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
