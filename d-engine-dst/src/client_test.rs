//! Tests for how a simulated client picks the node each write goes to, and for the book the
//! clients share: write numbers and what became of each write.
//!
//! The client starts with nodes 1, 2 and 3, as the driver starts them. A position in the list is
//! not a node id (node 1 is at position 0), so each test also catches a client that mixes them up.
//!
//! Every test names the wrong implementation it is there to catch (R6): if that implementation
//! would still pass the test, the test proves nothing and must be changed.

use std::collections::{BTreeMap, BTreeSet};

use rand::SeedableRng;
use rand_chacha::ChaCha8Rng;

use crate::client::Reply;
use crate::client::SimClient;
use crate::client::SimClients;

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

/// Two clients on nodes 1 to 3: the first starts at node 1, the second at node 2.
fn two_clients() -> SimClients {
    SimClients::new(vec![
        SimClient::new(vec![1, 2, 3], 0),
        SimClient::new(vec![1, 2, 3], 1),
    ])
}

/// One client on nodes 1 to 3, starting at node 2.
fn one_client() -> SimClients {
    SimClients::new(vec![SimClient::new(vec![1, 2, 3], 1)])
}

fn rng() -> ChaCha8Rng {
    ChaCha8Rng::seed_from_u64(0)
}

/// What `send` returned, without the value.
fn number_and_node(sent: Option<(u64, u32, bytes::Bytes)>) -> Option<(u64, u32)> {
    sent.map(|(number, node, _)| (number, node))
}

/// Catches: numbers that start elsewhere or repeat, a busy client sent a second write, or a client
/// sent to a node other than the one it would pick.
#[test]
fn test_clients_send_numbers_writes_from_one_until_every_client_is_busy() {
    let mut clients = two_clients();
    let mut rng = rng();

    let first = clients.send(&mut rng).expect("both clients are free");
    let second = clients.send(&mut rng).expect("one client is free");

    assert_eq!([first.0, second.0], [1, 2]);
    // One write went from each client, whichever order the seed picked them in.
    let mut nodes = [first.1, second.1];
    nodes.sort();
    assert_eq!(nodes, [1, 2]);
    assert_eq!(
        clients.send(&mut rng),
        None,
        "both clients have a write in flight"
    );
}

/// Catches: a success that is not recorded, is recorded without the value sent, is recorded as
/// unknown, does not free the client, or moves the client off the node that took the write.
#[test]
fn test_clients_success_is_acked_and_next_write_goes_to_same_node() {
    let mut clients = one_client();
    let mut rng = rng();
    let (number, node, value) = clients.send(&mut rng).unwrap();

    clients.finish(number, Reply::Success);

    assert_eq!(clients.acked(), &BTreeMap::from([(1, value)]));
    assert!(clients.unknown().is_empty());
    assert_eq!(number_and_node(clients.send(&mut rng)), Some((2, node)));
}

/// Catches: a failure recorded as acked, or a client that ignores the leader the reply named.
#[test]
fn test_clients_failure_naming_leader_is_unknown_and_next_write_goes_to_leader() {
    let mut clients = one_client();
    let mut rng = rng();
    let (number, _, _) = clients.send(&mut rng).unwrap();

    clients.finish(number, Reply::Failed { leader: Some(1) });

    assert!(clients.acked().is_empty());
    assert_eq!(clients.unknown(), &BTreeSet::from([1]));
    assert_eq!(number_and_node(clients.send(&mut rng)), Some((2, 1)));
}

/// Catches: a failure recorded as acked, or a client that stays on the failed node.
#[test]
fn test_clients_failure_naming_no_leader_is_unknown_and_next_write_goes_to_next_node() {
    let mut clients = one_client();
    let mut rng = rng();
    let (number, node, _) = clients.send(&mut rng).unwrap();
    assert_eq!(node, 2);

    clients.finish(number, Reply::Failed { leader: None });

    assert!(clients.acked().is_empty());
    assert_eq!(clients.unknown(), &BTreeSet::from([1]));
    assert_eq!(number_and_node(clients.send(&mut rng)), Some((2, 3)));
}

/// Catches: a book that quietly records a reply no client is waiting for, such as the same reply
/// handed over twice.
#[test]
#[should_panic(expected = "write 1 is not in flight on any client")]
fn test_clients_second_reply_to_one_write_panics() {
    let mut clients = one_client();
    let mut rng = rng();
    let (number, _, _) = clients.send(&mut rng).unwrap();
    clients.finish(number, Reply::Success);

    clients.finish(number, Reply::Success);
}

/// Catches: a book that records a reply to a write that was never sent.
#[test]
#[should_panic(expected = "write 7 is not in flight on any client")]
fn test_clients_reply_to_unsent_write_panics() {
    let mut clients = one_client();

    clients.finish(7, Reply::Success);
}

/// Catches: a book that sends the same value with every write, so a check could not tell one
/// write's value from another's.
#[test]
fn test_clients_each_write_carries_its_own_value() {
    let mut clients = one_client();
    let mut rng = rng();
    let (first, _, first_value) = clients.send(&mut rng).unwrap();
    clients.finish(first, Reply::Success);
    let (_, _, second_value) = clients.send(&mut rng).unwrap();

    assert_ne!(first_value, second_value);
}
