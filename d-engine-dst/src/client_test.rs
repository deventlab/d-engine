//! Tests for how a simulated client picks the node each write goes to.
//!
//! The client starts with nodes 1, 2 and 3, as the driver starts them. A position in the list is
//! not a node id (node 1 is at position 0), so each test also catches a client that mixes them up.
//!
//! Every test names the wrong implementation it is there to catch (R6): if that implementation
//! would still pass the test, the test proves nothing and must be changed.

use crate::client::SimClient;

/// Catches: a client that ignores the start position the seed picked, so every client starts at
/// the same node.
#[test]
fn test_client_first_write_goes_to_start_position() {
    let client = SimClient::new(vec![1, 2, 3], 1);

    assert_eq!(client.next_node(), 2);
}

/// Catches: a client that stays on a failed node, skips one, or runs past the last node instead
/// of going back to the first.
#[test]
fn test_client_without_leader_named_tries_each_node_in_turn() {
    let mut client = SimClient::new(vec![1, 2, 3], 1);

    let mut tried = vec![client.next_node()];
    for _ in 0..3 {
        client.try_next();
        tried.push(client.next_node());
    }

    assert_eq!(tried, [2, 3, 1, 2]);
}

/// Catches: a client that ignores the leader it was told, or uses the leader's id as a position
/// (id 2 as a position is node 3).
#[test]
fn test_client_told_leader_sends_next_write_there() {
    let mut client = SimClient::new(vec![1, 2, 3], 0);

    client.set_leader(2);

    assert_eq!(client.next_node(), 2);
}

/// Catches: a client that, after being told the leader, goes on in turn from where it was
/// before instead of from the leader.
#[test]
fn test_client_after_told_leader_fails_tries_the_node_after_it() {
    let mut client = SimClient::new(vec![1, 2, 3], 0);
    client.set_leader(3);

    client.try_next();

    assert_eq!(client.next_node(), 1);
}

/// Catches: a client that quietly carries on when a node names a leader outside the cluster,
/// which hides the bug that made the node name it.
#[test]
#[should_panic(expected = "leader 9 is not in [1, 2, 3]")]
fn test_client_told_leader_outside_cluster_panics() {
    let mut client = SimClient::new(vec![1, 2, 3], 0);

    client.set_leader(9);
}

/// Catches: a client that accepts a start position past the last node and fails only later, on
/// its first write.
#[test]
#[should_panic(expected = "start position 3 is outside [1, 2, 3]")]
fn test_client_start_position_outside_nodes_panics() {
    SimClient::new(vec![1, 2, 3], 3);
}
