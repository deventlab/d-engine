//! A simulated client. It starts with every node's id, as a real client starts with every node's
//! address, and does not know which node is leader.

/// Picks the node each write goes to.
pub struct SimClient {
    /// Every node, tried in turn while the client does not know the leader.
    nodes: Vec<u32>,
    /// Where the next write goes, as a position in `nodes`: the node the client was told is
    /// leader, or else the next one in turn. A success leaves it where it is.
    next_position: usize,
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
