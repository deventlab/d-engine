//! Simulated clients and the book they share. A client starts with every node's id, as a real
//! client starts with every node's address, and does not know which node is leader.
//!
//! The book only records: the driver sends each write to a node and brings back its reply. Every
//! write gets a number no other write has, so the end of the run can check that each write the
//! client was told succeeded is still there.

use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;
use rand::{Rng, seq::IteratorRandom};
use rand_chacha::ChaCha8Rng;

/// Picks the node each write goes to.
pub struct SimClient {
    /// Every node, tried in turn while the client does not know the leader.
    nodes: Vec<u32>,
    /// Where the next write goes, as a position in `nodes`: the node the client was told is
    /// leader, or else the next one in turn. A success leaves it where it is.
    next_position: usize,
    /// The number and value of the write sent and not answered yet. One write at a time.
    in_flight: Option<(u64, Bytes)>,
}

impl SimClient {
    /// Starts at `nodes[start_position]`; the seed picks it, so clients do not all start at the
    /// same node.
    pub fn new(
        nodes: Vec<u32>,
        start_position: usize,
    ) -> Self {
        assert!(
            start_position < nodes.len(),
            "start position {start_position} is outside {nodes:?}"
        );
        Self {
            nodes,
            next_position: start_position,
            in_flight: None,
        }
    }

    /// The node the next write goes to.
    pub fn next_node(&self) -> u32 {
        self.nodes[self.next_position]
    }

    /// The node replied that it is not leader and named the one that is: the next write goes
    /// there.
    ///
    /// # Panics
    /// If `leader_id` is not one of the client's nodes: a node named a leader that is not in the
    /// cluster.
    pub fn set_leader(
        &mut self,
        leader_id: u32,
    ) {
        self.next_position = self
            .nodes
            .iter()
            .position(|&id| id == leader_id)
            .unwrap_or_else(|| panic!("leader {leader_id} is not in {:?}", self.nodes));
    }

    /// The write failed and no leader was named: the next write goes to the next node in turn,
    /// back to the first after the last.
    pub fn try_next(&mut self) {
        self.next_position = (self.next_position + 1) % self.nodes.len();
    }
}

/// How a write ended, as the client sees it.
pub enum Reply {
    /// The write committed.
    Success,
    /// Anything else, a timeout included: the write may or may not be in the log. `leader` is
    /// the node the reply named as leader, if it named one.
    Failed { leader: Option<u32> },
}

/// Every client in a run, and the book they share: the next write number and what became of
/// each write.
pub struct SimClients {
    /// One to ten clients, as the seed picks; each has at most one write in flight.
    clients: Vec<SimClient>,
    /// The number the next write gets, whichever client sends it. It starts at 1 and only grows,
    /// so no two writes share a number.
    next_number: u64,
    /// Writes the client was told succeeded: number -> the value it sent.
    acked: BTreeMap<u64, Bytes>,
    /// Writes that ended any other way: each may or may not be in the log.
    unknown: BTreeSet<u64>,
}

impl SimClients {
    /// Every client starts with no write in flight; the first write gets number 1.
    pub fn new(clients: Vec<SimClient>) -> Self {
        Self {
            clients,
            next_number: 1,
            acked: BTreeMap::new(),
            unknown: BTreeSet::new(),
        }
    }

    /// Picks a client with no write in flight, gives its write the next number and returns the
    /// number with the node to send it to. `None` if every client has a write in flight.
    pub fn send(
        &mut self,
        rng: &mut ChaCha8Rng,
    ) -> Option<(u64, u32, Bytes)> {
        let client = self
            .clients
            .iter_mut()
            .filter(|client| client.in_flight.is_none())
            .choose(rng)?;
        let next = self.next_number;
        let value = Bytes::copy_from_slice(&rng.random::<u64>().to_be_bytes());
        client.in_flight = Some((next, value.clone()));
        self.next_number += 1;
        Some((next, client.next_node(), value))
    }

    /// Records how write `number` ended, frees the client that sent it, and picks the node its
    /// next write goes to: the same node after a success, the named leader, or the next node in
    /// turn.
    ///
    /// # Panics
    /// If no client has write `number` in flight: the driver mixed up its replies, or handed
    /// over one reply twice.
    pub fn finish(
        &mut self,
        number: u64,
        reply: Reply,
    ) {
        let client = self
            .clients
            .iter_mut()
            .find(|client| client.in_flight.as_ref().is_some_and(|(n, _)| *n == number))
            .unwrap_or_else(|| panic!("write {number} is not in flight on any client"));

        let (_, value) = client.in_flight.take().expect("found in flight above");

        match reply {
            Reply::Success => {
                self.acked.insert(number, value);
            }
            Reply::Failed {
                leader: Some(leader_id),
            } => {
                client.set_leader(leader_id);
                self.unknown.insert(number);
            }
            Reply::Failed { leader: None } => {
                client.try_next();
                self.unknown.insert(number);
            }
        }
    }

    /// The writes the client was told succeeded: what the receipt check needs.
    pub fn acked(&self) -> &BTreeMap<u64, Bytes> {
        &self.acked
    }

    /// The writes that ended any other way. Runs should end with some, or the clients never
    /// met a failure.
    pub fn unknown(&self) -> &BTreeSet<u64> {
        &self.unknown
    }

    /// True when no client has a write in flight: every write sent so far has its result.
    pub fn all_done(&self) -> bool {
        self.clients.iter().all(|client| client.in_flight.is_none())
    }
}
