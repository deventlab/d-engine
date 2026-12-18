//! The driver loop: one seed, one run. Each step acts on one network message, or on none when
//! the network is idle; then simulated time moves by one tick, so a timer can fire.
//!
//! Every node runs on an in-memory storage engine and state machine; the driver keeps a handle
//! to each, so it can read what a node has written and applied.
//!
//! [`SimCluster::snapshot`] shows every node as the checks see it, built only from what the driver
//! holds: the storage, the state machine and the probe of each node.
//!
//! Not here yet:
//! - Faults other than message loss: crashes, power loss, partitions.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use d_engine_core::RaftNodeConfig;
use d_engine_core::RaftProbe;
use d_engine_proto::common::NodeRole;
use d_engine_proto::common::NodeStatus;
use d_engine_proto::server::cluster::NodeMeta;
use d_engine_server::EmbeddedEngine;
use d_engine_server::LeaderInfo;
use rand::Rng;
use rand::SeedableRng;
use rand_chacha::ChaCha8Rng;

use crate::all_checks::AllChecks;
use crate::network::MessageInfo;
use crate::network::SimNetwork;
use crate::panics;
use crate::snapshot::ClusterSnapshot;
use crate::snapshot::LogEntryView;
use crate::snapshot::NodeView;
use crate::state_machine::MemStateMachine;
use crate::storage::MemStorageEngine;

/// How far simulated time moves in every step. One millisecond is the finest the clock can move,
/// so timers that fire close together still land in separate steps, with room for messages
/// between them.
///
/// Moving the clock is also what lets a step settle. The clock only moves once every task is
/// waiting and no blocking task is running, such as a node's fsync on the blocking pool. So a
/// step ends only after the node it reached has written to disk and sent its reply, however slow
/// the machine is.
const STEP_TICK: Duration = Duration::from_millis(1);

/// The range each seed draws its client timeout from, in milliseconds. The short end times out
/// before a write can commit, so many writes end with an unknown outcome; the long end outlasts
/// a whole leader change, so a write can wait through one.
const CLIENT_TIMEOUT_MS: std::ops::RangeInclusive<u64> = 10..=2000;

/// What one step did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Step {
    /// A message was delivered or lost.
    Message(MessageInfo),
    /// Nothing was pending.
    Idle,
}

/// One node, and the driver's handles to the storage and state machine it runs on.
struct SimNode {
    engine: EmbeddedEngine,
    storage: Arc<MemStorageEngine>,
    state_machine: MemStateMachine,
    probe: Arc<RaftProbe>,
}

impl SimNode {
    /// This node as the checks see it. Each source is read under its own lock: the storage and
    /// the state machine each give a consistent view of themselves, and the probe is written by
    /// the Raft loop, which does not run while the driver reads.
    fn view(
        &self,
        node_id: u32,
    ) -> NodeView {
        let storage = self.storage.view();
        let (applied_index, sm_digest) = self.state_machine.applied_and_digest();
        // Before the first save, nothing is on the disk: term 0, no vote.
        let (current_term, voted_for) = storage.hard_state.map_or((0, None), |hs| {
            // A vote is only a vote in the term it was cast in, and id 0 means none.
            let vote = hs
                .voted_for
                .filter(|v| v.voted_for_id != 0 && v.voted_for_term == hs.current_term)
                .map(|v| v.voted_for_id);
            (hs.current_term, vote)
        });
        NodeView {
            node_id,
            // No restarts yet.
            incarnation: 0,
            is_leader: self.probe.is_leader(),
            current_term,
            voted_for,
            log: storage.log.values().map(LogEntryView::from).collect(),
            durable_log: storage.durable_log.values().map(LogEntryView::from).collect(),
            commit_index: self.probe.commit_index(),
            applied_index,
            sm_digest,
        }
    }
}

/// A cluster of voters, each an embedded node on one shared [`SimNetwork`].
pub struct SimCluster {
    pub net: SimNetwork,
    nodes: Vec<SimNode>,
    /// Root of every node's data directory; removed by [`Self::stop`].
    dir: PathBuf,
    rng: ChaCha8Rng,
    /// How long a client write waits for its result, drawn from the seed.
    client_timeout: Duration,
    trace: Vec<Step>,
    checker: AllChecks,
    /// How many panics in the process [`step`](Self::step) has already reported or that came
    /// before this cluster started.
    panics_seen: usize,
}

impl SimCluster {
    /// Starts voters `1..=voters` under `dir`, which must not exist yet. Snapshots are off:
    /// they are not simulated (#502).
    ///
    /// # Panics
    /// If debug assertions are off: the engine's `debug_assert!`s are checks the simulation
    /// relies on. For speed, use a profile with `opt-level = 3` and `debug-assertions = true`.
    pub async fn start(
        seed: u64,
        voters: u32,
        loss_rate: f64,
        dir: PathBuf,
    ) -> Self {
        assert!(
            cfg!(debug_assertions),
            "the simulation needs debug assertions on"
        );
        assert!(!dir.exists(), "{} already exists", dir.display());
        panics::record();
        let panics_seen = panics::count();
        let mut rng = ChaCha8Rng::seed_from_u64(seed);
        // The tests draw the loss rate from a generator seeded the same way: a stream of its own
        // keeps every choice in the run independent of the loss rate.
        rng.set_stream(1);
        let client_timeout = Duration::from_millis(rng.random_range(CLIENT_TIMEOUT_MS));

        let net = SimNetwork::with_loss_rate(loss_rate);
        let mut nodes = Vec::new();
        for id in 1..=voters {
            let node_dir = dir.join(format!("node{id}"));
            let storage = Arc::new(MemStorageEngine::new());
            let state_machine = MemStateMachine::new();
            let (engine, inbound, probe) = EmbeddedEngine::start_with_transport(
                &node_dir,
                Arc::clone(&storage),
                state_machine.clone(),
                net.transport(id),
                seed,
                node_config(id, voters, client_timeout),
            )
            .await
            .expect("start node");
            net.register(id, inbound);
            nodes.push(SimNode {
                engine,
                storage,
                state_machine,
                probe,
            });
        }
        Self {
            net,
            nodes,
            dir,
            rng,
            client_timeout,
            trace: Vec::new(),
            checker: AllChecks::new(),
            panics_seen,
        }
    }

    /// Runs one step and records it in the trace, so a seed can be replayed. Then runs every check
    /// on the cluster as the step left it.
    ///
    /// # Errors
    /// The step number and every panic since the last step, on any thread; or else every rule
    /// the cluster now breaks.
    pub async fn step(&mut self) -> Result<(), String> {
        let step = match self.net.deliver_next(&mut self.rng).await {
            Some(message) => Step::Message(message),
            None => Step::Idle,
        };
        tokio::time::sleep(STEP_TICK).await;

        self.trace.push(step);

        // A node whose task panicked just stops, which breaks no rule: report the panic itself.
        let panics = panics::since(self.panics_seen);
        if !panics.is_empty() {
            self.panics_seen += panics.len();
            return Err(format!("step {}: {}", self.trace.len(), panics.join("\n")));
        }

        // Every check starts its error with the step number, so it is not added here.
        self.checker.check(&self.snapshot())
    }

    /// How long a client write waits for its result, drawn from the seed.
    pub fn client_timeout(&self) -> Duration {
        self.client_timeout
    }

    /// Every step run so far, in order.
    pub fn trace(&self) -> &[Step] {
        &self.trace
    }

    /// Every node as the checks see it now, in node id order. `step` is the number of steps run.
    pub fn snapshot(&self) -> ClusterSnapshot {
        ClusterSnapshot {
            step: self.trace.len() as u64,
            nodes: (1..).zip(&self.nodes).map(|(id, node)| node.view(id)).collect(),
        }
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
    ///
    /// # Errors
    /// Every node that did not stop cleanly, for example because its task panicked. The other
    /// nodes are still stopped and the directory is still removed.
    pub async fn stop(self) -> Result<(), String> {
        let mut errors = Vec::new();
        for (id, node) in (1..).zip(&self.nodes) {
            if let Err(e) = node.engine.stop().await {
                errors.push(format!("node {id} did not stop cleanly: {e}"));
            }
        }
        let _ = std::fs::remove_dir_all(&self.dir);
        if errors.is_empty() {
            Ok(())
        } else {
            Err(errors.join("\n"))
        }
    }
}

fn node_config(
    id: u32,
    voters: u32,
    client_timeout: Duration,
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
    config.raft.general_raft_timeout_duration_in_ms = client_timeout.as_millis() as u64;
    config
}
