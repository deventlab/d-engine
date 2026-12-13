use d_engine_proto::server::election::VotedFor;

use super::super::*;

/// Test atomic leader_id operations (Phase 2: performance optimization)
#[test]
fn test_shared_state_current_leader_default() {
    let shared = SharedState::new(1, None, None, None);

    // Default: no leader (0 = None)
    assert_eq!(shared.current_leader(), None);
}

#[test]
fn test_shared_state_set_current_leader() {
    let shared = SharedState::new(1, None, None, None);

    // Set leader
    shared.set_current_leader(5);
    assert_eq!(shared.current_leader(), Some(5));

    // Update leader
    shared.set_current_leader(3);
    assert_eq!(shared.current_leader(), Some(3));
}

#[test]
fn test_shared_state_clear_current_leader() {
    let shared = SharedState::new(1, None, None, None);

    // Set then clear
    shared.set_current_leader(5);
    assert_eq!(shared.current_leader(), Some(5));

    shared.clear_current_leader();
    assert_eq!(shared.current_leader(), None);
}

#[test]
fn test_shared_state_leader_zero_means_none() {
    let shared = SharedState::new(1, None, None, None);

    // Explicitly set to 0 (same as clear)
    shared.set_current_leader(0);
    assert_eq!(shared.current_leader(), None);

    // Set valid leader
    shared.set_current_leader(2);
    assert_eq!(shared.current_leader(), Some(2));

    // Clear via set_current_leader(0)
    shared.set_current_leader(0);
    assert_eq!(shared.current_leader(), None);
}

#[test]
fn test_shared_state_leader_clone() {
    let shared1 = SharedState::new(1, None, None, None);
    shared1.set_current_leader(10);

    // Clone preserves leader_id
    let shared2 = shared1.clone();
    assert_eq!(shared2.current_leader(), Some(10));

    // Clones are independent
    shared2.set_current_leader(20);
    assert_eq!(shared1.current_leader(), Some(10)); // Original unchanged
    assert_eq!(shared2.current_leader(), Some(20));
}

#[test]
fn test_shared_state_leader_debug() {
    let shared = SharedState::new(1, None, None, None);
    shared.set_current_leader(7);

    // Debug format includes current_leader
    let debug_str = format!("{shared:?}");
    assert!(debug_str.contains("current_leader"));
    assert!(debug_str.contains("7"));
}

#[test]
fn test_shared_state_leader_lifecycle() {
    let shared = SharedState::new(1, None, None, None);

    // 1. Start: no leader
    assert_eq!(shared.current_leader(), None);

    // 2. AppendEntries from node 3
    shared.set_current_leader(3);
    assert_eq!(shared.current_leader(), Some(3));

    // 3. Leader step down (higher term)
    shared.clear_current_leader();
    assert_eq!(shared.current_leader(), None);

    // 4. New leader elected
    shared.set_current_leader(5);
    assert_eq!(shared.current_leader(), Some(5));
}

/// Scenario 1: First time discovering leader (follower receives first AppendEntries)
/// Scenario 2: Same leader sends heartbeat (no change)
/// Scenario 3: Leader changes (new leader elected)
/// Scenario 4: Candidate votes for self (uncommitted)
/// Scenario 5: Candidate becomes leader (uncommitted → committed)
/// Scenario 6: Node restart - same leader still exists (CRITICAL FIX)
/// Scenario 7: Node restart - leader changed during downtime
/// Scenario 8: Term advances but no leader yet
/// Scenario 9: Leader step down (leader discovers higher term)
/// Scenario 10: Multiple leader changes in sequence
/// Scenario 11: Edge case - same leader but term regressed (network partition recovery)
/// Scenario 12: Learner node receives leader info
/// A hard state written by `encode_to_vec` comes back unchanged from `decode`, with and without
/// a vote: a node restarts with exactly the term and vote it saved.
#[test]
fn test_hard_state_encoding_round_trips() {
    use d_engine_proto::server::election::VotedFor;

    for state in [
        crate::HardState {
            current_term: 0,
            voted_for: None,
        },
        crate::HardState {
            current_term: 7,
            voted_for: Some(VotedFor {
                voted_for_id: 3,
                voted_for_term: 7,
                committed: true,
            }),
        },
    ] {
        let decoded = crate::HardState::decode(&state.encode_to_vec()).unwrap();
        assert_eq!(decoded.current_term, state.current_term);
        assert_eq!(decoded.voted_for, state.voted_for);
    }
}

/// Bytes that are not an encoded hard state are an error, never a default state: a node must not
/// start believing it never voted.
#[test]
fn test_hard_state_decode_rejects_garbage() {
    assert!(crate::HardState::decode(&[0xff, 0xff, 0xff]).is_err());
}

/// The bytes on disk for a known hard state. A storage engine keeps these bytes across upgrades,
/// so the encoding must not change: if a field number or type changed, every node upgraded onto
/// an existing disk would read back a different term or vote. The round-trip test above cannot
/// catch that, because it encodes and decodes with the same new code.
#[test]
fn test_hard_state_encoding_is_stable_on_disk() {
    let state = HardState {
        current_term: 5,
        voted_for: Some(VotedFor {
            voted_for_id: 3,
            voted_for_term: 5,
            committed: true,
        }),
    };

    assert_eq!(
        state.encode_to_vec(),
        // current_term = 5; voted_for { id = 3, term = 5, committed = true }
        vec![0x08, 0x05, 0x12, 0x06, 0x08, 0x03, 0x10, 0x05, 0x18, 0x01]
    );
}

/// A vote written without the `committed` flag, as a version that did not have the flag wrote
/// it, reads back as not committed. A restarted node then treats it as a vote for a candidate,
/// not as a known leader, and waits to hear from the leader before routing clients.
#[test]
fn test_hard_state_vote_written_without_the_committed_flag_reads_as_uncommitted() {
    // current_term = 5; voted_for { id = 3, term = 5 } with no committed field
    let bytes = [0x08, 0x05, 0x12, 0x04, 0x08, 0x03, 0x10, 0x05];

    let state = HardState::decode(&bytes).unwrap();

    assert_eq!(state.current_term, 5);
    assert_eq!(
        state.voted_for,
        Some(VotedFor {
            voted_for_id: 3,
            voted_for_term: 5,
            committed: false,
        })
    );
}

/// Draws `n` numbers from the node's generator.
fn draws(
    shared: &mut SharedState,
    n: usize,
) -> Vec<u64> {
    use rand::Rng;
    (0..n).map(|_| shared.rng.random::<u64>()).collect()
}

/// Same seed, same node: the election timeouts repeat, so a simulation run can be replayed.
#[test]
fn test_shared_state_rng_same_seed_and_node_draws_the_same_sequence() {
    let mut a = SharedState::new(1, None, None, Some(7));
    let mut b = SharedState::new(1, None, None, Some(7));

    assert_eq!(draws(&mut a, 8), draws(&mut b, 8));
}

/// Same seed, different nodes: each node gets its own sequence, so nodes started from one
/// seed do not time out together and split every vote.
#[test]
fn test_shared_state_rng_same_seed_different_nodes_draw_different_sequences() {
    let mut node1 = SharedState::new(1, None, None, Some(7));
    let mut node2 = SharedState::new(2, None, None, Some(7));

    assert_ne!(draws(&mut node1, 8), draws(&mut node2, 8));
}

/// No seed (production): every node draws from a fresh OS seed, never from a fixed one.
#[test]
fn test_shared_state_rng_without_seed_differs_between_nodes() {
    let mut a = SharedState::new(1, None, None, None);
    let mut b = SharedState::new(1, None, None, None);

    assert_ne!(draws(&mut a, 8), draws(&mut b, 8));
}

/// A role change clones `SharedState`. The clone must carry on from where the generator was,
/// not start over: starting over would replay the same timeouts after every role change.
#[test]
fn test_shared_state_clone_carries_on_the_rng_sequence() {
    let mut reference = SharedState::new(1, None, None, Some(7));
    let expected = draws(&mut reference, 4);

    let mut before = SharedState::new(1, None, None, Some(7));
    let first = draws(&mut before, 2);
    let mut after = before.clone();
    let rest = draws(&mut after, 2);

    assert_eq!([first, rest].concat(), expected);
}
