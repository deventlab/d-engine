//! # Comprehensive Raft Unit Test Scenarios
//!
//! This module contains comprehensive unit tests for the Raft consensus implementation.
//! These tests follow the Raft paper (https://raft.github.io) and best practices for
//! consensus algorithm testing.
//!
//! ## Test Organization
//!
//! Tests are organized into the following categories:
//!
//! ### A. Role Transition Tests (State Machine Validation)
//!
//! These tests verify the correctness of the Raft role state machine - that transitions
//! between states (Follower, Candidate, Leader, Learner) follow Raft protocol rules.
//!
//! **Key Invariants:**
//! - Only specific role transitions are valid
//! - Invalid transitions are rejected with errors
//! - State machine rules prevent protocol violations
//!
//! #### A1. Valid Transition Paths
//! - **A1.1**: Follower → Candidate → Leader → Follower (normal election and step-down)
//! - **A1.2**: Follower → Candidate → Follower (election failure)
//! - **A1.3**: Follower → Candidate → Leader (normal election success)
//! - **A1.4**: Candidate → Follower (discovered higher term)
//! - **A1.5**: Candidate → Candidate (invalid: cannot re-become Candidate)
//! - **A1.6**: Leader → Follower (valid: step down on higher term)
//! - **A1.7**: Leader → Candidate (invalid: cannot become Candidate)
//! - **A1.8**: Leader → Leader (invalid: already Leader)
//! - **A1.9**: Learner → Follower (valid: learner promotion path)
//! - **A1.10**: Learner → Candidate (invalid: learners cannot vote)
//! - **A1.11**: Learner → Leader (invalid: learners are non-voting)
//! - **A1.12**: (removed in #517: no role switches into Learner)
//!
//! #### A2. Follower Role Entry/Exit
//! - **A2.1**: Switch to Follower with leader_id=Some(X) - discovers known leader
//! - **A2.2**: Switch to Follower with leader_id=None - no leader known
//! - **A2.3**: Follower state reset: voted_for should be cleared
//! - **A2.4**: Follower state reset: term should not change on transition
//!
//! #### A3. Candidate Role Entry/Exit
//! - **A3.1**: Switch to Candidate - increments term
//! - **A3.2**: Switch to Candidate - sets voted_for to self
//! - **A3.3**: Switch to Candidate - clears leader info (no leader in candidate state)
//! - **A3.4**: Candidate timeout triggers election (tested with tokio fake timer)
//!
//! #### A4. Leader Role Entry/Exit
//! - **A4.1**: Switch to Leader - writes nothing to disk
//! - **A4.2**: Switch to Leader - initializes peer tracking (next_index, match_index)
//! - **A4.3**: Switch to Leader - initializes cluster metadata cache
//! - **A4.4**: Switch to Leader - sends noop entry for leadership verification
//! - **A4.5**: Leadership verification succeeds - leader established
//! - **A4.6**: Leadership verification fails - auto-downgrades to Follower
//! - **A4.7**: Single-node cluster - skips peer initialization
//!
//! #### A5. Learner Role Entry/Exit
//! - **A5.1**: (removed in #517: no role switches into Learner)
//! - **A5.2**: Learner promotion to Follower
//! - **A5.3**: (removed in #517: no role switches into Learner)
//!
//! ### B. InternalEvent Handling Tests (Individual Event Processing)
//!
//! These tests verify that each role switch and each InternalEvent variant is processed
//! correctly and sends appropriate notifications to listeners.
//!
//! #### B1. Switch to Follower (`RoleTransition::Follower`, applied by `apply_transition`)
//! - **B1.1**: Valid transition and state reset
//! - **B1.2**: leader_change notification sent with correct leader_id and term
//! - **B1.3**: voted_for reset when becoming Follower
//!
//! #### B2. Switch to Candidate (`RoleTransition::Candidate`)
//! - **B2.1**: Valid transition from Follower to Candidate
//! - **B2.2**: leader_change notification sent with None (no leader)
//!
//! #### B3. Switch to Leader (`RoleTransition::Leader`)
//! - **B3.1**: Valid transition from Candidate to Leader
//! - **B3.2**: leader_change notification sent with self node_id
//! - **B3.3**: Peer next_index initialized to last_entry_id + 1
//! - **B3.4**: Peer match_index initialized to 0
//! - **B3.5**: Cluster metadata cache populated
//! - **B3.6**: Leadership verification via noop entry
//! - **B3.7**: Auto-downgrade to Follower on verification failure
//!
//! #### B4. (removed in #517)
//! A node is a learner from the start (it joins as one); no role switches into Learner.
//!
//! #### B5. (removed in #455)
//! Commit notifications no longer exist: committed entries are delivered by `process_committed()`
//! at the end of each loop iteration, driven by `commit_index`. See `commit_path_tests.rs`.
//!
//! #### B6. LeaderDiscovered Event
//! - **B6.1**: Notification sent to leader_change listeners
//! - **B6.2**: Does NOT change current role (no state transition)
//! - **B6.3**: Multiple listeners receive notification
//!
//! #### B7. Replayed message
//! - **B7.1**: A message carried by `RoleTransition::Follower { replay }` goes to the front of the
//!   inbound buffer, so the new role handles it before later messages
//!   (`test_candidate_step_down_handles_the_handed_over_message_before_later_ones`)
//!
//! #### B8. CreateSnapshotEvent (migrated from P4 event_tx → P2 internal_event_tx)
//! - **B8.1**: Follower — dispatch returns Ok, snapshot task spawned in background
//! - **B8.2**: Candidate — RoleViolation is non-fatal, swallowed by dispatch layer
//!
//! #### B9. SnapshotCreated (migrated from P4 event_tx → P2 internal_event_tx)
//! - **B9.1**: Follower + Err payload — dispatch returns Ok (non-fatal error swallowed)
//! - **B9.2**: Candidate — RoleViolation non-fatal, swallowed by dispatch layer
//!
//! #### B10. StepDownSelfRemoved (migrated from P4 event_tx → P2 internal_event_tx)
//! - **B10.1**: Leader — handle_self_removed returns a switch to Follower; the loop applies it at once
//!
//! #### B11. MembershipApplied (migrated from P4 event_tx → P2 internal_event_tx)
//! - **B11.1**: Follower — RoleViolation swallowed; leader-specific logic in membership_change_test
//! - **B11.2**: Candidate — RoleViolation non-fatal, swallowed by dispatch layer
//!
//! #### B12. PromoteReadyLearners (migrated from P4 event_tx → P2 internal_event_tx)
//! - **B12.1**: Follower — RoleViolation swallowed; leader-specific logic in membership_change_test
//! - **B12.2**: Candidate — RoleViolation non-fatal, swallowed by dispatch layer
//!
//! #### B13. LogPurgeCompleted (migrated from P4 event_tx → P2 internal_event_tx)
//! - **B13.1**: Follower — dispatch returns Ok, last_purged_index updated
//! - **B13.2**: Candidate — RoleViolation non-fatal, swallowed by dispatch layer
//!
//! ### C. Leader Initialization Tests (Peer State Setup)
//!
//! These tests verify that newly elected leaders correctly initialize peer state
//! for log replication. This is critical for correctness as incorrect initialization
//! can lead to divergent logs.
//!
//! #### C1. Peer Index Initialization (Raft §5.3)
//! - **C1.1**: Single peer - next_index = last_entry_id + 1, match_index = 0
//! - **C1.2**: Two peer cluster - both peers initialized correctly
//! - **C1.3**: Three peer cluster - all peers initialized correctly
//! - **C1.4**: Five peer cluster - all peers initialized correctly
//! - **C1.5**: Match index starts at 0 for all peers
//! - **C1.6**: Learner peers also initialized (tracked separately)
//! - **C1.7**: Mixed voter/learner cluster initialization
//!
//! #### C2. Cluster Metadata Caching (Hot Path Optimization)
//! - **C2.1**: replication_peers() called to populate cache
//! - **C2.2**: voters() called for quorum calculation
//! - **C2.3**: Cache includes all active peers
//! - **C2.4**: Learners tracked separately from voters
//! - **C2.5**: Single-node cluster skips peer initialization
//!
//! ### D. Leadership Verification Tests (Raft §5.4.2)
//!
//! According to Raft paper, leader must append entry with its own term before
//! committing entries from previous terms. These tests verify this critical behavior.
//!
//! #### D1. Leadership Verification Success Path
//! - **D1.1**: Noop entry appended with current term
//! - **D1.2**: Majority of peers respond positively
//! - **D1.3**: Leader maintains role when verification succeeds
//!
//! #### D2. Leadership Verification Failure Path
//! - **D2.1**: Majority of peers timeout/fail to respond
//! - **D2.2**: Leader auto-downgrades to Follower
//! - **D2.3**: Single-node cluster always succeeds
//!
//! #### D3. Quorum Calculation Edge Cases
//! - **D3.1**: Exactly majority quorum (3-node cluster, 2 responses)
//! - **D3.2**: Minority failure (5-node cluster, 3+ responses needed)
//! - **D3.3**: Network partition - minority side loses leadership
//!
//! ### E. Notification and Listener Tests
//!
//! These tests verify the notification system works correctly for business logic
//! to react to Raft state changes.
//!
//! #### E1. Leader Change Notifications
//! - **E1.1**: Leader discovered - notification sent with leader_id
//! - **E1.2**: No leader (Candidate/Learner state) - notification with None
//! - **E1.3**: Multiple listeners receive all notifications
//! - **E1.4**: Watch channel deduplication (identical notifications)
//!
//! #### E2. (removed in #455)
//! Commit notifications no longer exist; see B5.
//!
//! #### E3. Role Transition Notifications (Test-Only)
//! - **E3.1**: Role transition listener triggered on every role change
//! - **E3.2**: Multiple role transition listeners supported
//!
//! ### F. Event Loop Priority and Ordering Tests
//!
//! These tests verify the critical event priority ordering in Raft::run() main loop.
//! The `biased` select! ensures deterministic priority: P0 > P1 > P2 > P3 > P4.
//! This ordering prevents starvation and ensures critical events are processed first.
//!
//! Reference: tokio::select! with biased ensures branch order matters
//!
//! #### F1. Event Priority
//!
//! The loop is a biased select, polled in this order: shutdown, tick, internal events, client
//! commands, inbound messages.
//! - **F1.1**: Shutdown wins over events already waiting; none is handled or answered
//!   (`test_shutdown_wins_over_events_already_waiting`; for events already buffered:
//!   `process_inbound_events_tests::test_shutdown_drops_pending_events_without_responding`)
//! - **F1.2**: A flood of inbound messages does not starve the tick. Not covered here: whether
//!   the inbound channel is non-empty at every poll depends on task scheduling.
//!
//! #### F2. Election Timeouts
//! - **F2.1**: Follower election timeout → switch to Candidate
//!   (`test_follower_election_timeout_switches_to_candidate_at_once`)
//! - **F2.2**: Candidate timeout → new election round
//!   (`candidate_state_test::test_tick_triggers_new_election_round_on_success`)
//! - **F2.3**: A leader its quorum still answers stays leader on tick
//!   (`lease_send_ts_test::test_leader_stays_when_silence_is_inside_the_limit`)
//! - **F2.4**: A candidate that wins is Leader before any AppendEntries response is handled
//!   (`test_candidate_winning_election_switches_to_leader_at_once`)
//!
//! ### G. Error Cases and Edge Cases
//!
//! These tests verify robustness and correct error handling.
//!
//! #### G1. Invalid State Transitions
//! - **G1.1**: All invalid transitions return error
//! - **G1.2**: State unchanged after failed transition
//!
//! #### G2. Single-Node Cluster Special Cases
//! - **G2.1**: Single node is always leader (no peers needed)
//! - **G2.2**: Election always succeeds (no votes needed)
//! - **G2.3**: No peer replication needed
//!
//! #### G3. Concurrent Event Handling
//! - **G3.1**: (removed in #455) commit listeners no longer exist
//! - **G3.2**: InternalEvents arriving while processing previous event
//!
//! #### G4. Listener Registration Edge Cases
//! - **G4.1**: Register listeners after role transitions
//! - **G4.2**: Listener registration/deregistration during events
//!
//! ### H. Node Joining
//!
//! Joining is tested where each step happens; this file holds no joining tests.
//! - **H1**: A node configured as a learner starts as Learner, a voter as Follower (d-engine-server
//!   `builder_test::test_build_starts_a_learner_as_learner_and_a_voter_as_follower`)
//! - **H2**: Join request, snapshot metadata, join before run: `learner_state_test` and
//!   `membership_change_test` (`test_join_cluster_*`), d-engine-server
//!   `node_test::test_learner_bootstrap_success`
//! - **H3**: A learner accepts the leader's AppendEntries
//!   (`learner_state_test::test_learner_handles_append_entries_success`)
//! - **H4**: Catch-up and promotion: `membership_change_test` (`test_caught_up_*`,
//!   `test_process_pending_promotions`, `test_partial_batch_promotion`),
//!   `learner_state_test::test_learner_promotion_keeps_the_leader_it_follows`
//! - **H5**: A learner never counts toward commit
//!   (`commit_index_test::test_handle_append_result_excludes_learner_from_quorum`)
//! - **H6**: A snapshot from a stale leader term is rejected
//!   (`follower_state_test::test_follower_rejects_install_snapshot_from_stale_leader_term`)
//!
//! ### I. Drain-Based Batch Architecture Tests (NEW)
//!
//! These tests verify the new drain-based batching architecture for client command processing.
//! This architecture replaces timeout-based batching with channel-driven batching:
//! - Main loop: recv() blocks for first command → try_recv() drains all pending
//! - Immediate flush on wakeup (no batch_timeout delay)
//! - Role-specific behavior: Leader batches, Follower/Candidate reject writes
//! - Read consistency policies: Linearizable, Lease, Eventual
//!
//! **Priorities**: P0 (Critical path, 8 tests) + P1 (Performance, 3 tests)
//!
//! #### I1. BatchBuffer Unit Tests
//! - **I1.1**: Single item no batching - immediate processing
//! - **I1.2**: Max batch size cap - respects size limit (300 items)
//! - **I1.3**: Empty flush idempotent - no panic on empty buffer
//! - **I1.4**: Degenerate batch size - max_batch_size=1 processing
//! - **I1.5**: Metrics tracking - drain vs heartbeat trigger counts
//! - **I1.6**: Natural batching - multiple cycles with smaller batches
//!
//! #### I2. Leader Command Drain (P0 - Critical)
//! - **I2.1**: Single command drain immediately - zero latency for single write
//! - **I2.2**: High load max batch cap - 1000 items split across 300-item batches
//!
//! #### I3. Role-Specific Behavior (P0 - Critical)
//! - **I3.1**: Follower eventual read local processing - no redirect to leader
//! - **I3.2**: Follower write request rejection - error response for writes
//! - **I3.3**: Candidate commands handling - buffering during election
//!
//! #### I4. Performance Validation (P1)
//! - **I4.1**: Medium load natural batching - 50 items with 20-item batches
//! - **I4.2**: Mixed workload read/write coexistence - concurrent reads and writes
//! - **I4.3**: Burst load recovery after spike - spike absorption and recovery
//!
//! ## Test Infrastructure
//!
//! ### Tools and Utilities
//! - `MockBuilder`: Create minimal Raft instances with mocked dependencies
//! - `MockMembership`: Mock cluster topology
//! - `MockRaftLog`: Mock log storage
//! - `MockReplicationCore`: Mock log replication
//! - `MockElectionCore`: Mock voting
//! - `tokio::time::pause()` + `advance()`: Deterministic timing control
//! - `mpsc/watch` channels: Listener notification testing
//!
//! ### Raft Protocol Compliance
//! All tests must follow the Raft paper precisely:
//! - Raft paper: https://raft.github.io
//! - Leader election rules (§5.2)
//! - Log replication rules (§5.3)
//! - Quorum and safety properties (§5.4)
//! - Leadership verification (§5.4.2)
//!
//! ### Test Characteristics
//! - Deterministic: Use fake timers for time-dependent tests
//! - Isolated: Mock all external dependencies
//! - Fast: Complete suite should run in <10 seconds
//! - Comprehensive: Cover normal path, error path, and edge cases
//! - Clear: Test names and comments explain what is being tested and why
