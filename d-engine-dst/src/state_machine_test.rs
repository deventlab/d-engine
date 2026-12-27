use std::sync::Arc;
use std::sync::Mutex;

use async_trait::async_trait;
use bytes::Bytes;
use d_engine_core::ApplyEntry;
use d_engine_core::Command;
use d_engine_core::Error;
use d_engine_core::StateMachine;
use d_engine_core::state_machine_test::StateMachineBuilder;
use d_engine_core::state_machine_test::StateMachineTestSuite;
use d_engine_proto::common::LogId;
use d_engine_proto::server::storage::SnapshotMetadata;
use tempfile::TempDir;

use crate::state_machine::MemStateMachine;

/// Runs the shared state machine contract on the in-memory state machine. A restart and a crash
/// both go through `power_loss`, so the suite checks that `power_loss` keeps what was durable.
struct MemStateMachineBuilder {
    /// The state machine the last `build()` or `reopen()` returned: the "disk" a restart opens.
    last: Mutex<Option<Arc<MemStateMachine>>>,
}

impl MemStateMachineBuilder {
    fn new() -> Self {
        Self {
            last: Mutex::new(None),
        }
    }

    fn last(&self) -> Arc<MemStateMachine> {
        Arc::clone(self.last.lock().unwrap().as_ref().expect("build() runs before reopen()"))
    }

    fn remember(
        &self,
        sm: MemStateMachine,
    ) -> Arc<dyn StateMachine> {
        let sm = Arc::new(sm);
        *self.last.lock().unwrap() = Some(Arc::clone(&sm));
        sm
    }
}

#[async_trait]
impl StateMachineBuilder for MemStateMachineBuilder {
    async fn build(&self) -> Result<Arc<dyn StateMachine>, Error> {
        Ok(self.remember(MemStateMachine::new()))
    }

    /// A clean restart: the state machine was closed or dropped, which writes everything out.
    async fn reopen(&self) -> Result<Arc<dyn StateMachine>, Error> {
        let old = self.last();
        old.checkpoint();
        Ok(self.remember(old.power_loss()))
    }

    /// A crash: only what the last checkpoint or snapshot install wrote is found.
    async fn build_from_crash_image(&self) -> Result<Option<Arc<dyn StateMachine>>, Error> {
        Ok(Some(Arc::new(self.last().power_loss())))
    }

    async fn cleanup(&self) -> Result<(), Error> {
        Ok(())
    }
}

#[tokio::test]
async fn test_mem_state_machine_meets_the_state_machine_contract() -> Result<(), Error> {
    StateMachineTestSuite::run_all_tests(MemStateMachineBuilder::new()).await
}

/// Entry `index` sets `key` to `value`.
fn insert(
    index: u64,
    key: &'static str,
    value: &'static str,
) -> ApplyEntry {
    ApplyEntry {
        index,
        term: 1,
        command: Command::Insert {
            key: Bytes::from_static(key.as_bytes()),
            value: Bytes::from_static(value.as_bytes()),
        },
    }
}

fn get(
    sm: &MemStateMachine,
    key: &str,
) -> Option<Bytes> {
    sm.get(key.as_bytes()).unwrap()
}

/// A power loss takes the data and the position back to the last checkpoint, together (R-17).
///
/// Balance service: entry 3 sets Zhang San's balance to 100, entry 5 to 200, and a checkpoint
/// ran after entry 3. After the power loss the node is at entry 3 with a balance of 100, and
/// replays entries 4 and 5 from the log. A balance of 200 at position 3 would apply entry 5
/// twice on a replay; a balance of 100 at position 5 would never apply it.
#[tokio::test]
async fn test_power_loss_takes_data_and_position_back_to_the_last_checkpoint() {
    let sm = MemStateMachine::new();
    sm.apply_chunk(&[
        insert(1, "a", "1"),
        insert(2, "b", "1"),
        insert(3, "zhang", "100"),
    ])
    .await
    .unwrap();
    sm.checkpoint();
    sm.apply_chunk(&[insert(4, "a", "2"), insert(5, "zhang", "200")]).await.unwrap();

    let restarted = sm.power_loss();
    assert_eq!(restarted.last_applied(), LogId { term: 1, index: 3 });
    assert_eq!(get(&restarted, "zhang"), Some(Bytes::from_static(b"100")));
    assert_eq!(get(&restarted, "a"), Some(Bytes::from_static(b"1")));
}

/// The state machine after a power loss keeps what was checkpointed before it through the next
/// power loss, without a new checkpoint.
#[tokio::test]
async fn test_power_loss_twice_keeps_what_was_checkpointed_before_the_first() {
    let sm = MemStateMachine::new();
    sm.apply_chunk(&[insert(1, "a", "1")]).await.unwrap();
    sm.checkpoint();

    let once = sm.power_loss();
    once.apply_chunk(&[insert(2, "a", "2")]).await.unwrap();
    let twice = once.power_loss();

    assert_eq!(twice.last_applied(), LogId { term: 1, index: 1 });
    assert_eq!(get(&twice, "a"), Some(Bytes::from_static(b"1")));
}

/// A snapshot exports what has been applied, not what was last checkpointed. The engine reads
/// `last_applied()` before and after the export and rejects a position outside that range, so
/// exporting the checkpointed copy would get the snapshot rejected whenever a checkpoint lags.
#[tokio::test]
async fn test_snapshot_exports_what_was_applied_not_what_was_checkpointed() {
    let dir = TempDir::new().unwrap();
    let sm = MemStateMachine::new();
    sm.apply_chunk(&[insert(1, "a", "1")]).await.unwrap();
    sm.checkpoint();
    sm.apply_chunk(&[insert(2, "a", "2")]).await.unwrap();

    let position = sm.generate_snapshot_data(dir.path().join("snap")).await.unwrap();
    assert_eq!(position, LogId { term: 1, index: 2 });

    let other = MemStateMachine::new();
    let metadata = SnapshotMetadata {
        last_included: Some(position),
        ..Default::default()
    };
    other
        .apply_snapshot_from_file(&metadata, dir.path().join("snap"))
        .await
        .unwrap();
    assert_eq!(get(&other, "a"), Some(Bytes::from_static(b"2")));
}

/// A snapshot install is durable when it returns: a power loss right after it, with no
/// checkpoint, keeps the installed data and position. Otherwise the node restarts behind the
/// snapshot, while the entries it covers may already be gone from the log.
#[tokio::test]
async fn test_snapshot_install_survives_a_power_loss_without_a_checkpoint() {
    let dir = TempDir::new().unwrap();
    let leader = MemStateMachine::new();
    leader.apply_chunk(&[insert(1, "a", "1"), insert(2, "b", "2")]).await.unwrap();
    let position = leader.generate_snapshot_data(dir.path().join("snap")).await.unwrap();

    let follower = MemStateMachine::new();
    let metadata = SnapshotMetadata {
        last_included: Some(position),
        ..Default::default()
    };
    follower
        .apply_snapshot_from_file(&metadata, dir.path().join("snap"))
        .await
        .unwrap();

    let restarted = follower.power_loss();
    assert_eq!(restarted.last_applied(), position);
    assert_eq!(get(&restarted, "b"), Some(Bytes::from_static(b"2")));
}

/// Two nodes that applied the same entries have the same digest; a different value changes it.
/// The state machine safety check compares nodes only through this digest.
#[tokio::test]
async fn test_digest_is_equal_for_the_same_data_and_differs_for_different_data() {
    let a = MemStateMachine::new();
    let b = MemStateMachine::new();
    let c = MemStateMachine::new();
    a.apply_chunk(&[insert(1, "x", "1"), insert(2, "y", "2")]).await.unwrap();
    b.apply_chunk(&[insert(1, "x", "1"), insert(2, "y", "2")]).await.unwrap();
    c.apply_chunk(&[insert(1, "x", "1"), insert(2, "y", "3")]).await.unwrap();

    assert_eq!(a.digest(), b.digest());
    assert_ne!(a.digest(), c.digest());
}

/// Where a key ends and its value begins is part of the data: ("ab", "c") and ("a", "bc") hold
/// the same bytes in a row but are different states, and must not look equal to the check.
#[tokio::test]
async fn test_digest_tells_apart_the_same_bytes_split_differently() {
    let a = MemStateMachine::new();
    let b = MemStateMachine::new();
    a.apply_chunk(&[insert(1, "ab", "c")]).await.unwrap();
    b.apply_chunk(&[insert(1, "a", "bc")]).await.unwrap();

    assert_ne!(a.digest(), b.digest());
}

/// A clean shutdown writes everything out: `close()` followed by a power loss keeps every
/// applied entry. The builder's `reopen` checkpoints on its own, so the contract suite does not
/// catch a `close()` that forgets to.
#[tokio::test]
async fn test_close_then_power_loss_keeps_everything_applied() {
    let sm = MemStateMachine::new();
    sm.apply_chunk(&[insert(1, "a", "1")]).await.unwrap();
    sm.close().unwrap();

    let restarted = sm.power_loss();
    assert_eq!(restarted.last_applied(), LogId { term: 1, index: 1 });
    assert_eq!(get(&restarted, "a"), Some(Bytes::from_static(b"1")));
}

fn snapshot_at(index: u64) -> SnapshotMetadata {
    SnapshotMetadata {
        last_included: Some(LogId { term: 1, index }),
        ..Default::default()
    }
}

/// Installing a snapshot replaces the whole state: a key the snapshot does not hold is gone
/// afterwards. Merging the snapshot into the old data would leave a state no node ever had.
#[tokio::test]
async fn test_snapshot_install_removes_keys_the_snapshot_does_not_hold() {
    let dir = TempDir::new().unwrap();
    let leader = MemStateMachine::new();
    leader.apply_chunk(&[insert(1, "a", "1")]).await.unwrap();
    let position = leader.generate_snapshot_data(dir.path().join("snap")).await.unwrap();

    let follower = MemStateMachine::new();
    follower.apply_chunk(&[insert(1, "stale", "x")]).await.unwrap();
    follower
        .apply_snapshot_from_file(&snapshot_at(position.index), dir.path().join("snap"))
        .await
        .unwrap();

    assert_eq!(get(&follower, "stale"), None);
    assert_eq!(get(&follower, "a"), Some(Bytes::from_static(b"1")));
}

/// Empty keys and values, and bytes that are not text, come back exactly as they were exported.
#[tokio::test]
async fn test_snapshot_round_trip_keeps_empty_and_binary_keys_and_values() {
    let dir = TempDir::new().unwrap();
    let leader = MemStateMachine::new();
    let pairs: [(&[u8], &[u8]); 3] = [
        (b"", b"empty key"),
        (b"empty value", b""),
        (&[0, 255, 7], &[255; 300]),
    ];
    let chunk: Vec<ApplyEntry> = pairs
        .iter()
        .zip(1..)
        .map(|((key, value), index)| ApplyEntry {
            index,
            term: 1,
            command: Command::Insert {
                key: Bytes::copy_from_slice(key),
                value: Bytes::copy_from_slice(value),
            },
        })
        .collect();
    leader.apply_chunk(&chunk).await.unwrap();
    let position = leader.generate_snapshot_data(dir.path().join("snap")).await.unwrap();

    let follower = MemStateMachine::new();
    follower
        .apply_snapshot_from_file(&snapshot_at(position.index), dir.path().join("snap"))
        .await
        .unwrap();
    for (key, value) in pairs {
        assert_eq!(follower.get(key).unwrap().as_deref(), Some(value));
    }
    assert_eq!(follower.digest(), leader.digest());
}

/// A snapshot file cut short fails the install and leaves the old state in place. Installing
/// the pairs read so far would lose the rest without a trace.
#[tokio::test]
async fn test_snapshot_cut_short_fails_and_keeps_the_old_state() {
    let dir = TempDir::new().unwrap();
    let leader = MemStateMachine::new();
    leader.apply_chunk(&[insert(1, "a", "1"), insert(2, "b", "2")]).await.unwrap();
    let position = leader.generate_snapshot_data(dir.path().join("snap")).await.unwrap();
    let file = dir.path().join("snap").join("snapshot");
    let full = std::fs::read(&file).unwrap();

    let follower = MemStateMachine::new();
    follower.apply_chunk(&[insert(1, "old", "x")]).await.unwrap();
    // Cut inside the last value, then inside the last length field.
    for cut in [full.len() - 1, full.len() - 1 - 8] {
        std::fs::write(&file, &full[..cut]).unwrap();
        let result = follower
            .apply_snapshot_from_file(&snapshot_at(position.index), dir.path().join("snap"))
            .await;
        assert!(
            result.is_err(),
            "a file cut at {cut} of {} bytes must fail",
            full.len()
        );
        assert_eq!(get(&follower, "old"), Some(Bytes::from_static(b"x")));
        assert_eq!(follower.last_applied(), LogId { term: 1, index: 1 });
    }
}

/// A length field larger than what is left fails the install instead of allocating that much.
#[tokio::test]
async fn test_snapshot_with_a_length_past_the_end_fails() {
    let dir = TempDir::new().unwrap();
    std::fs::create_dir_all(dir.path().join("snap")).unwrap();
    std::fs::write(
        dir.path().join("snap").join("snapshot"),
        u64::MAX.to_be_bytes(),
    )
    .unwrap();

    let sm = MemStateMachine::new();
    let result = sm.apply_snapshot_from_file(&snapshot_at(1), dir.path().join("snap")).await;
    assert!(result.is_err());
}

/// A clone is a handle to the same state: what the engine applies through its copy, the driver
/// reads through its own. A clone that copied the state would show the driver a node that never
/// applies anything.
#[tokio::test]
async fn test_clone_sees_what_the_other_handle_applies() {
    let handed_to_engine = MemStateMachine::new();
    let kept_by_driver = handed_to_engine.clone();
    handed_to_engine.apply_chunk(&[insert(1, "a", "1")]).await.unwrap();

    assert_eq!(kept_by_driver.last_applied(), LogId { term: 1, index: 1 });
    assert_eq!(get(&kept_by_driver, "a"), Some(Bytes::from_static(b"1")));
}

/// A power loss gives a new state, not one shared with the handle of the node that lost power:
/// writes left over from the old node must not reach the restarted one.
#[tokio::test]
async fn test_power_loss_does_not_share_state_with_the_old_handle() {
    let old = MemStateMachine::new();
    let restarted = old.power_loss();
    old.apply_chunk(&[insert(1, "late", "x")]).await.unwrap();

    assert_eq!(get(&restarted, "late"), None);
}

/// The driver reads the applied index and the digest in one call, and both must describe what
/// is applied now, not what was checkpointed: the state machine safety check compares nodes
/// only through this pair.
#[tokio::test]
async fn test_applied_and_digest_pairs_the_applied_index_with_the_live_digest() {
    let sm = MemStateMachine::new();
    sm.apply_chunk(&[insert(1, "a", "1")]).await.unwrap();
    sm.checkpoint();
    sm.apply_chunk(&[insert(2, "a", "2")]).await.unwrap();

    let same_data = MemStateMachine::new();
    same_data
        .apply_chunk(&[insert(1, "a", "1"), insert(2, "a", "2")])
        .await
        .unwrap();
    assert_eq!(sm.applied_and_digest(), (2, same_data.digest()));
}

/// The digest is kept between steps, so every chunk must refresh it, not only the first one.
#[tokio::test]
async fn test_digest_after_a_second_chunk_matches_applying_both_in_one_chunk() {
    let two_chunks = MemStateMachine::new();
    two_chunks.apply_chunk(&[insert(1, "x", "1")]).await.unwrap();
    let after_first = two_chunks.digest();
    two_chunks.apply_chunk(&[insert(2, "x", "2")]).await.unwrap();

    let one_chunk = MemStateMachine::new();
    one_chunk
        .apply_chunk(&[insert(1, "x", "1"), insert(2, "x", "2")])
        .await
        .unwrap();
    assert_eq!(two_chunks.digest(), one_chunk.digest());
    assert_ne!(two_chunks.digest(), after_first);
}

/// After a power loss the digest describes the checkpointed data the node came back with, not
/// the data it lost.
#[tokio::test]
async fn test_power_loss_digest_matches_the_checkpointed_data() {
    let sm = MemStateMachine::new();
    sm.apply_chunk(&[insert(1, "a", "1")]).await.unwrap();
    sm.checkpoint();
    sm.apply_chunk(&[insert(2, "a", "2")]).await.unwrap();
    let restarted = sm.power_loss();

    let checkpointed = MemStateMachine::new();
    checkpointed.apply_chunk(&[insert(1, "a", "1")]).await.unwrap();
    assert_eq!(restarted.digest(), checkpointed.digest());
}

/// A snapshot install is durable at once, digest included: after a power loss with no
/// checkpoint, the node's digest is still the leader's.
#[tokio::test]
async fn test_snapshot_install_then_power_loss_keeps_the_installed_digest() {
    let dir = TempDir::new().unwrap();
    let leader = MemStateMachine::new();
    leader.apply_chunk(&[insert(1, "a", "1"), insert(2, "b", "2")]).await.unwrap();
    let position = leader.generate_snapshot_data(dir.path().join("snap")).await.unwrap();

    let follower = MemStateMachine::new();
    follower.apply_chunk(&[insert(1, "stale", "x")]).await.unwrap();
    follower.checkpoint();
    follower
        .apply_snapshot_from_file(&snapshot_at(position.index), dir.path().join("snap"))
        .await
        .unwrap();

    assert_eq!(follower.power_loss().digest(), leader.digest());
}

/// Applying one index twice is an engine bug and fails at once. Writing the same key again at
/// the same index leaves the data and digest unchanged, so no later check could see it.
#[tokio::test]
#[should_panic(expected = "index 3 applied twice")]
async fn test_apply_same_index_twice_panics() {
    let sm = MemStateMachine::new();
    sm.apply_chunk(&[insert(3, "zhang", "100")]).await.unwrap();
    sm.apply_chunk(&[insert(3, "zhang", "100")]).await.unwrap();
}

/// After a power loss the node replays the entries after its checkpoint: applying them again is
/// not a second application, because the power loss took them back.
#[tokio::test]
async fn test_replay_after_power_loss_applies_the_lost_indexes_again() {
    let sm = MemStateMachine::new();
    sm.apply_chunk(&[insert(3, "zhang", "100")]).await.unwrap();
    sm.checkpoint();
    sm.apply_chunk(&[insert(4, "a", "2"), insert(5, "zhang", "200")]).await.unwrap();

    let restarted = sm.power_loss();
    restarted
        .apply_chunk(&[insert(4, "a", "2"), insert(5, "zhang", "200")])
        .await
        .unwrap();
    assert_eq!(restarted.last_applied(), LogId { term: 1, index: 5 });
}
