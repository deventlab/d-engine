use std::fs;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;

use bytes::Bytes;
use d_engine_proto::client::WriteCommand;
use d_engine_proto::client::write_command::Batch;
use d_engine_proto::client::write_command::BatchOp as ProtoBatchOp;
use d_engine_proto::client::write_command::Insert;
use d_engine_proto::client::write_command::Operation;
use d_engine_proto::client::write_command::batch_op::Op;
use d_engine_proto::common::Entry;
use d_engine_proto::common::EntryPayload;
use d_engine_proto::common::LogId;
use d_engine_proto::common::entry_payload::Payload;
use d_engine_proto::server::storage::SnapshotMetadata;
use prost::Message;
use tracing_test::traced_test;

use crate::DefaultStateMachineHandler;
use crate::DefaultStateMachineWriter;
use crate::MockSnapshotPolicy;
use crate::MockStateMachine;
use crate::MockTypeConfig;
use crate::StateMachineHandler;
use crate::StateMachineWriterOps;
#[cfg(feature = "watch")]
use crate::broadcast_watch_events;
use crate::new_reader_writer_pair;
use crate::test_utils::received_snapshot;
use crate::test_utils::snapshot_config;

fn batch_entry(
    index: u64,
    key: &[u8],
    value: &[u8],
) -> Entry {
    let write_cmd = WriteCommand {
        operation: Some(Operation::Batch(Batch {
            ops: vec![ProtoBatchOp {
                op: Some(Op::Insert(Insert {
                    key: Bytes::copy_from_slice(key),
                    value: Bytes::copy_from_slice(value),
                })),
            }],
        })),
    };
    let mut buf = Vec::new();
    write_cmd.encode(&mut buf).unwrap();
    Entry {
        index,
        term: 1,
        payload: Some(EntryPayload {
            payload: Some(Payload::Command(Bytes::from(buf))),
        }),
    }
}

#[cfg(test)]
mod apply_chunk_test {

    use d_engine_proto::common::EntryPayload;

    use super::*;

    fn noop_entry(index: u64) -> Entry {
        Entry {
            index,
            term: 1,
            payload: Some(EntryPayload::noop()),
        }
    }

    fn create_test_handler(
        path: &str,
        apply_chunk_error: bool,
        last_applied_index: Option<u64>,
    ) -> (
        DefaultStateMachineHandler<MockTypeConfig>,
        DefaultStateMachineWriter<MockTypeConfig>,
    ) {
        let mut state_machine = MockStateMachine::new();
        if apply_chunk_error {
            state_machine
                .expect_apply_chunk()
                .returning(|_| Err(std::io::Error::other("Test error")));
        } else {
            state_machine.expect_apply_chunk().returning(|_| Ok(vec![]));
        }
        new_reader_writer_pair::<MockTypeConfig>(
            1,
            last_applied_index.unwrap_or(0),
            Arc::new(state_machine),
            PathBuf::from(path),
            snapshot_config(PathBuf::from(path)),
            MockSnapshotPolicy::new(),
            None,
            Arc::new(AtomicUsize::new(0)),
        )
    }

    #[tokio::test]
    async fn test_apply_chunk_updates_last_applied_case1() {
        let (handler, writer) = create_test_handler(
            "/tmp/test_apply_chunk_updates_last_applied_case1",
            false,
            None,
        );

        assert_eq!(handler.last_applied(), 0);

        let chunk = vec![noop_entry(90), noop_entry(100)];
        let result = writer.apply_chunk(chunk).await;

        assert!(result.is_ok());
        assert_eq!(handler.last_applied(), 100);
    }

    #[tokio::test]
    async fn test_apply_chunk_updates_last_applied_case2() {
        let (handler, writer) = create_test_handler(
            "/tmp/test_apply_chunk_updates_last_applied_case2",
            false,
            None,
        );

        assert_eq!(handler.last_applied(), 0);

        let chunk = vec![noop_entry(50), noop_entry(70)];
        let result = writer.apply_chunk(chunk).await;

        assert!(result.is_ok());
        assert_eq!(handler.last_applied(), 70);
    }

    #[tokio::test]
    async fn test_apply_chunk_handles_empty_chunk() {
        let (handler, writer) =
            create_test_handler("/tmp/test_apply_chunk_handles_empty_chunk", false, Some(2));

        let chunk = vec![noop_entry(1), noop_entry(2)];
        let result = writer.apply_chunk(chunk).await;
        assert!(result.is_ok());
        assert_eq!(handler.last_applied(), 2);

        // Empty chunk: last_applied must not regress
        let result = writer.apply_chunk(vec![]).await;
        assert!(result.is_ok());
        assert_eq!(handler.last_applied(), 2);
    }

    /// apply_chunk must NOT advance last_applied when the state machine returns an error.
    ///
    /// Raft at-most-once: an entry that fails to apply must not be acknowledged.
    /// last_applied advancing past a failed entry would cause the leader to believe
    /// it was committed into the SM, silently losing the write.
    #[tokio::test]
    async fn test_apply_chunk_with_state_machine_io_error() {
        let (handler, writer) = create_test_handler(
            "/tmp/test_apply_chunk_with_state_machine_io_error",
            true,
            None,
        );

        assert_eq!(handler.last_applied(), 0);

        let result = writer.apply_chunk(vec![noop_entry(50)]).await;
        assert!(result.is_err());
        assert_eq!(handler.last_applied(), 0);
    }

    /// A Command::Batch that fails must not advance last_applied and must not
    /// broadcast any watch events.
    ///
    /// Batch is an atomic operation: partial application is not allowed.
    /// Watch subscribers must not see events for keys that were never mutated.
    #[cfg(feature = "watch")]
    #[tokio::test]
    async fn test_apply_chunk_batch_failure_is_atomic_no_side_effects() {
        // Build a proto-encoded Batch entry with one Insert op
        let cmd = WriteCommand {
            operation: Some(Operation::Batch(Batch {
                ops: vec![ProtoBatchOp {
                    op: Some(Op::Insert(Insert {
                        key: Bytes::from_static(b"k1"),
                        value: Bytes::from_static(b"v1"),
                    })),
                }],
            })),
        };
        let mut buf = Vec::new();
        cmd.encode(&mut buf).unwrap();
        let batch_entry = Entry {
            index: 5,
            term: 1,
            payload: Some(EntryPayload {
                payload: Some(Payload::Command(Bytes::from(buf))),
            }),
        };

        // Handler with watch channel so we can observe broadcast behaviour
        let (watch_tx, mut watch_rx) = tokio::sync::broadcast::channel(16);
        let mut sm = MockStateMachine::new();
        sm.expect_apply_chunk()
            .returning(|_| Err(std::io::Error::other("batch failed")));

        let (handler, writer) = new_reader_writer_pair::<MockTypeConfig>(
            1,
            0,
            Arc::new(sm),
            PathBuf::from("/tmp/test_batch_failure_atomic"),
            snapshot_config(PathBuf::from("/tmp/test_batch_failure_atomic")),
            MockSnapshotPolicy::new(),
            Some(watch_tx),
            Arc::new(AtomicUsize::new(0)),
        );

        let result = writer.apply_chunk(vec![batch_entry]).await;

        assert!(result.is_err());
        assert_eq!(
            handler.last_applied(),
            0,
            "last_applied must not advance on batch failure"
        );
        assert!(
            watch_rx.try_recv().is_err(),
            "failed batch must not emit watch events"
        );
    }

    /// #436 (StateMachineWriter split) baseline: pins down that a *successful*
    /// apply_chunk broadcasts a watch event through the real integration path — not just
    /// via a direct `broadcast_watch_events()` call (see `broadcast_watch_events_tests`
    /// below, which tests that method in isolation) and not just the failure/no-event case
    /// above. `watch_event_tx`/`prev_kv_watcher_count` are moving to `DefaultStateMachineWriter`
    /// in that split — this must keep passing unchanged afterward.
    #[cfg(feature = "watch")]
    #[tokio::test]
    async fn test_apply_chunk_broadcasts_watch_event_on_success() {
        let cmd = WriteCommand {
            operation: Some(Operation::Batch(Batch {
                ops: vec![ProtoBatchOp {
                    op: Some(Op::Insert(Insert {
                        key: Bytes::from_static(b"k1"),
                        value: Bytes::from_static(b"v1"),
                    })),
                }],
            })),
        };
        let mut buf = Vec::new();
        cmd.encode(&mut buf).unwrap();
        let entry = Entry {
            index: 7,
            term: 1,
            payload: Some(EntryPayload {
                payload: Some(Payload::Command(Bytes::from(buf))),
            }),
        };

        let (watch_tx, mut watch_rx) = tokio::sync::broadcast::channel(16);
        let mut sm = MockStateMachine::new();
        sm.expect_apply_chunk().returning(|entries| {
            Ok(entries.iter().map(|e| crate::ApplyResult::success(e.index)).collect())
        });

        let (handler, writer) = new_reader_writer_pair::<MockTypeConfig>(
            1,
            0,
            Arc::new(sm),
            PathBuf::from("/tmp/test_apply_chunk_broadcasts_watch_event_on_success"),
            snapshot_config(PathBuf::from(
                "/tmp/test_apply_chunk_broadcasts_watch_event_on_success",
            )),
            MockSnapshotPolicy::new(),
            Some(watch_tx),
            Arc::new(AtomicUsize::new(0)),
        );

        let result = writer.apply_chunk(vec![entry]).await;

        assert!(result.is_ok());
        assert_eq!(handler.last_applied(), 7);
        let event = watch_rx.try_recv().expect("successful apply must emit a watch event");
        let _ = event; // exact WatchResponse shape already covered by broadcast_watch_events_tests
    }
}

/// #436 (StateMachineWriter split) baseline: pins down that `wait_applied()` is
/// actually woken by the *real* `apply_chunk()` path — every existing test in
/// `wait_applied_test.rs` only exercises `wait_applied()`'s own logic via the test-only
/// `test_simulate_apply()` bypass, never via a real apply. This must keep passing once
/// `last_applied`/the notify channel move into a shared `AppliedState` held by both
/// `DefaultStateMachineHandler` (reader) and `DefaultStateMachineWriter`.
#[cfg(test)]
mod apply_chunk_wakes_wait_applied_test {
    use std::sync::Arc;
    use std::time::Duration;

    use d_engine_proto::common::Entry;
    use d_engine_proto::common::EntryPayload;

    use crate::MockSnapshotPolicy;
    use crate::MockStateMachine;
    use crate::MockTypeConfig;
    use crate::StateMachineHandler;
    use crate::StateMachineWriterOps;
    use crate::test_utils::snapshot_config;

    fn noop_entry(index: u64) -> Entry {
        Entry {
            index,
            term: 1,
            payload: Some(EntryPayload::noop()),
        }
    }

    #[tokio::test]
    async fn test_apply_chunk_wakes_real_wait_applied_waiter() {
        let mut sm = MockStateMachine::new();
        sm.expect_apply_chunk().returning(|_| Ok(vec![]));

        let (handler, writer) = super::new_reader_writer_pair::<MockTypeConfig>(
            1,
            0,
            Arc::new(sm),
            std::path::PathBuf::from("/tmp/test_apply_chunk_wakes_real_wait_applied_waiter"),
            snapshot_config(std::path::PathBuf::from(
                "/tmp/test_apply_chunk_wakes_real_wait_applied_waiter",
            )),
            MockSnapshotPolicy::new(),
            None,
            Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        );
        let handler = Arc::new(handler);
        let applier = Arc::new(writer);

        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(20)).await;
            applier.apply_chunk(vec![noop_entry(10)]).await.unwrap();
        });

        // Waiter is registered BEFORE the real apply_chunk runs — must be woken by the
        // real notify_tx.send() inside apply_chunk, not a test-only bypass.
        let result = handler.wait_applied(10, Duration::from_millis(200)).await;
        assert!(
            result.is_ok(),
            "real apply_chunk must wake a concurrent wait_applied waiter"
        );
        assert_eq!(handler.last_applied(), 10);
    }
}

/// Verifies the decode boundary: raw proto `Entry` → `ApplyEntry` transition happens inside
/// `DefaultStateMachineHandler::apply_chunk`, not inside the state machine.
///
/// The state machine mock's `apply_chunk` receives `&[ApplyEntry]` with fully decoded `Command`
/// variants. It never sees raw proto bytes.
#[cfg(test)]
mod decode_boundary_tests {
    use bytes::Bytes;
    use d_engine_proto::client::WriteCommand;
    use d_engine_proto::client::write_command::Insert;
    use d_engine_proto::client::write_command::Operation;
    use d_engine_proto::common::EntryPayload;
    use d_engine_proto::common::entry_payload::Payload;
    use prost::Message;

    use super::*;
    use crate::ApplyResult;
    use crate::BatchOp;
    use crate::Command;
    use crate::MockSnapshotPolicy;
    use crate::MockStateMachine;
    use crate::MockTypeConfig;
    use crate::test_utils::snapshot_config;

    fn noop_entry(index: u64) -> Entry {
        Entry {
            index,
            term: 1,
            payload: Some(EntryPayload::noop()),
        }
    }

    fn insert_entry(
        index: u64,
        key: &[u8],
        value: &[u8],
    ) -> Entry {
        let cmd = WriteCommand {
            operation: Some(Operation::Insert(Insert {
                key: Bytes::copy_from_slice(key),
                value: Bytes::copy_from_slice(value),
            })),
        };
        let mut buf = Vec::new();
        cmd.encode(&mut buf).unwrap();
        Entry {
            index,
            term: 1,
            payload: Some(EntryPayload {
                payload: Some(Payload::Command(Bytes::from(buf))),
            }),
        }
    }

    fn config_entry(index: u64) -> Entry {
        use d_engine_proto::common::AddNode;
        use d_engine_proto::common::membership_change::Change;
        Entry {
            index,
            term: 1,
            payload: Some(EntryPayload::config(Change::AddNode(AddNode {
                node_id: 1,
                address: "127.0.0.1:4000".to_string(),
                status: 0,
            }))),
        }
    }

    /// SM receives `ApplyEntry` with `Command::Insert` — the handler decoded the proto bytes.
    #[tokio::test]
    async fn test_handler_decodes_insert_before_sm_receives_it() {
        let mut sm = MockStateMachine::new();
        sm.expect_apply_chunk()
            .withf(|entries| {
                entries.len() == 1
                    && matches!(
                        &entries[0].command,
                        Command::Insert { key, .. } if key == &Bytes::from_static(b"mykey")
                    )
            })
            .returning(|chunk| Ok(vec![ApplyResult::success(chunk[0].index)]));

        let (handler, writer) = new_reader_writer_pair::<MockTypeConfig>(
            1,
            0,
            Arc::new(sm),
            std::path::PathBuf::from("/tmp/test_decode_insert_boundary"),
            snapshot_config(std::path::PathBuf::from("/tmp/test_decode_insert_boundary")),
            MockSnapshotPolicy::new(),
            None,
            Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        );

        let result = writer.apply_chunk(vec![insert_entry(5, b"mykey", b"myval")]).await;
        assert!(result.is_ok());
        assert_eq!(handler.last_applied(), 5);
    }

    /// Noop entries reach the SM as `Command::Noop` — index continuity is preserved.
    #[tokio::test]
    async fn test_handler_noop_reaches_sm_as_command_noop() {
        let mut sm = MockStateMachine::new();
        sm.expect_apply_chunk()
            .withf(|entries| entries.len() == 1 && matches!(entries[0].command, Command::Noop))
            .returning(|chunk| Ok(vec![ApplyResult::success(chunk[0].index)]));

        let (handler, writer) = new_reader_writer_pair::<MockTypeConfig>(
            1,
            0,
            Arc::new(sm),
            std::path::PathBuf::from("/tmp/test_decode_noop_boundary"),
            snapshot_config(std::path::PathBuf::from("/tmp/test_decode_noop_boundary")),
            MockSnapshotPolicy::new(),
            None,
            Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        );

        let result = writer.apply_chunk(vec![noop_entry(3)]).await;
        assert!(result.is_ok());
        assert_eq!(handler.last_applied(), 3);
    }

    /// Config entries become Command::Noop — SM receives a Noop at the config index.
    /// This ensures sm.last_applied advances to the config index, so ReadIndex drain works.
    #[tokio::test]
    async fn test_handler_config_entry_becomes_noop_last_applied_advances() {
        let mut sm = MockStateMachine::new();
        sm.expect_apply_chunk()
            .withf(|entries| entries.len() == 1 && matches!(entries[0].command, Command::Noop))
            .returning(|chunk| Ok(chunk.iter().map(|e| ApplyResult::success(e.index)).collect()));

        let (handler, writer) = new_reader_writer_pair::<MockTypeConfig>(
            1,
            0,
            Arc::new(sm),
            std::path::PathBuf::from("/tmp/test_decode_config_boundary"),
            snapshot_config(std::path::PathBuf::from("/tmp/test_decode_config_boundary")),
            MockSnapshotPolicy::new(),
            None,
            Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        );

        let result = writer.apply_chunk(vec![config_entry(7)]).await;
        assert!(result.is_ok());
        // last_applied must reach 7 — Config was at commit index 7.
        assert_eq!(handler.last_applied(), 7);
    }

    /// Mixed batch: noop + config + insert. Config becomes Noop; SM receives 3 entries in order.
    #[tokio::test]
    async fn test_handler_mixed_batch_config_becomes_noop_order_preserved() {
        let mut sm = MockStateMachine::new();
        sm.expect_apply_chunk()
            .withf(|entries| {
                entries.len() == 3
                    && matches!(entries[0].command, Command::Noop)
                    && matches!(entries[1].command, Command::Noop) // config → noop
                    && matches!(&entries[2].command, Command::Insert { .. })
            })
            .returning(|chunk| Ok(chunk.iter().map(|e| ApplyResult::success(e.index)).collect()));

        let (handler, writer) = new_reader_writer_pair::<MockTypeConfig>(
            1,
            0,
            Arc::new(sm),
            std::path::PathBuf::from("/tmp/test_decode_mixed_boundary"),
            snapshot_config(std::path::PathBuf::from("/tmp/test_decode_mixed_boundary")),
            MockSnapshotPolicy::new(),
            None,
            Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        );

        // indices: 10=noop, 11=config(→noop), 12=insert — all 3 forwarded to SM
        let chunk = vec![
            noop_entry(10),
            config_entry(11),
            insert_entry(12, b"k", b"v"),
        ];
        let result = writer.apply_chunk(chunk).await;
        assert!(result.is_ok());
        assert_eq!(handler.last_applied(), 12);
    }

    /// Handler decodes a proto-encoded Batch entry and forwards Command::Batch
    /// with correct ops to the state machine — no raw bytes reach the SM.
    ///
    /// Mirrors test_handler_decodes_insert_before_sm_receives_it for the Batch path.
    #[tokio::test]
    async fn test_handler_decodes_batch_before_sm_receives_it() {
        let mut sm = MockStateMachine::new();
        sm.expect_apply_chunk()
            .withf(|entries| {
                entries.len() == 1
                    && matches!(
                        &entries[0].command,
                        Command::Batch { ops } if ops.len() == 1
                            && matches!(&ops[0], BatchOp::Insert { key, .. } if key == &Bytes::from_static(b"mykey"))

                    )
            })
            .returning(|chunk| Ok(vec![ApplyResult::success(chunk[0].index)]));

        let (handler, writer) = new_reader_writer_pair::<MockTypeConfig>(
            1,
            0,
            Arc::new(sm),
            std::path::PathBuf::from("/tmp/test_handler_decodes_batch_before_sm_receives_it"),
            snapshot_config(std::path::PathBuf::from(
                "/tmp/test_handler_decodes_batch_before_sm_receives_it",
            )),
            MockSnapshotPolicy::new(),
            None,
            Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        );

        let result = writer.apply_chunk(vec![batch_entry(5, b"mykey", b"myval")]).await;
        assert!(result.is_ok());
        assert_eq!(handler.last_applied(), 5);
    }
}

#[cfg(feature = "watch")]
mod broadcast_watch_events_tests {
    use bytes::Bytes;
    use d_engine_proto::client::WatchEventType;

    use super::*;
    use crate::ApplyEntry;
    use crate::ApplyResult;
    use crate::BatchOp;
    use crate::Command;

    /// Build an `ApplyEntry` directly from a `Command` — no proto encoding needed.
    /// `broadcast_watch_events` receives already-decoded entries; tests mirror that reality.
    fn apply_entry(
        index: u64,
        command: Command,
    ) -> ApplyEntry {
        ApplyEntry {
            index,
            term: 1,
            command,
        }
    }

    fn succeeded(index: u64) -> ApplyResult {
        ApplyResult {
            index,
            succeeded: true,
        }
    }

    fn failed(index: u64) -> ApplyResult {
        ApplyResult {
            index,
            succeeded: false,
        }
    }

    #[tokio::test]
    async fn test_broadcast_insert_event() {
        let (tx, mut rx) = tokio::sync::broadcast::channel(10);

        let entry = apply_entry(
            1,
            Command::Insert {
                key: Bytes::from_static(b"key1"),
                value: Bytes::from_static(b"value1"),
            },
        );

        broadcast_watch_events(&[entry], &[succeeded(1)], &tx, None);

        let event = rx.recv().await.unwrap();
        assert_eq!(event.key, Bytes::from_static(b"key1"));
        assert_eq!(event.value, Bytes::from_static(b"value1"));
        assert_eq!(event.event_type, WatchEventType::Put as i32);
    }

    #[tokio::test]
    async fn test_broadcast_delete_event() {
        let (tx, mut rx) = tokio::sync::broadcast::channel(10);

        let entry = apply_entry(
            1,
            Command::Delete {
                key: Bytes::from_static(b"key1"),
            },
        );

        broadcast_watch_events(&[entry], &[succeeded(1)], &tx, None);

        let event = rx.recv().await.unwrap();
        assert_eq!(event.key, Bytes::from_static(b"key1"));
        assert_eq!(event.value, Bytes::new());
        assert_eq!(event.event_type, WatchEventType::Delete as i32);
    }

    // CAS succeeded → watcher receives Put event with new value
    #[tokio::test]
    async fn test_broadcast_cas_success() {
        let (tx, mut rx) = tokio::sync::broadcast::channel(10);

        let entry = apply_entry(
            1,
            Command::CompareAndSwap {
                key: Bytes::from_static(b"lock"),
                expected: Some(Bytes::from_static(b"owner1")),
                value: Bytes::from_static(b"owner2"),
            },
        );

        broadcast_watch_events(&[entry], &[succeeded(1)], &tx, None);

        let event = rx.recv().await.unwrap();
        assert_eq!(event.key, Bytes::from_static(b"lock"));
        assert_eq!(event.value, Bytes::from_static(b"owner2"));
        assert_eq!(event.event_type, WatchEventType::Put as i32);
    }

    // CAS failed → no watch event emitted (key unchanged)
    #[tokio::test]
    async fn test_broadcast_cas_failure_no_event() {
        let (tx, mut rx) = tokio::sync::broadcast::channel(10);

        let entry = apply_entry(
            1,
            Command::CompareAndSwap {
                key: Bytes::from_static(b"lock"),
                expected: Some(Bytes::from_static(b"wrong_owner")),
                value: Bytes::from_static(b"owner2"),
            },
        );

        broadcast_watch_events(&[entry], &[failed(1)], &tx, None);

        assert!(
            rx.try_recv().is_err(),
            "Expected no watch event for failed CAS"
        );
    }

    // Multiple CAS: only succeeded ones emit events
    #[tokio::test]
    async fn test_broadcast_mixed_cas_success_and_failure() {
        let (tx, mut rx) = tokio::sync::broadcast::channel(10);

        let entries = vec![
            apply_entry(
                1,
                Command::CompareAndSwap {
                    key: Bytes::from_static(b"k1"),
                    expected: Some(Bytes::from_static(b"v0")),
                    value: Bytes::from_static(b"v1"),
                },
            ),
            apply_entry(
                2,
                Command::CompareAndSwap {
                    key: Bytes::from_static(b"k2"),
                    expected: Some(Bytes::from_static(b"wrong")),
                    value: Bytes::from_static(b"v2"),
                },
            ),
            apply_entry(
                3,
                Command::CompareAndSwap {
                    key: Bytes::from_static(b"k3"),
                    expected: None,
                    value: Bytes::from_static(b"v3"),
                },
            ),
        ];
        let results = vec![succeeded(1), failed(2), succeeded(3)];

        broadcast_watch_events(&entries, &results, &tx, None);

        // k1 succeeded → Put event
        let event1 = rx.recv().await.unwrap();
        assert_eq!(event1.key, Bytes::from_static(b"k1"));
        assert_eq!(event1.value, Bytes::from_static(b"v1"));
        assert_eq!(event1.event_type, WatchEventType::Put as i32);

        // k3 succeeded → Put event (k2 failed, skipped)
        let event2 = rx.recv().await.unwrap();
        assert_eq!(event2.key, Bytes::from_static(b"k3"));
        assert_eq!(event2.value, Bytes::from_static(b"v3"));
        assert_eq!(event2.event_type, WatchEventType::Put as i32);

        assert!(rx.try_recv().is_err(), "Expected no further events");
    }

    // Insert + failed CAS + Delete → only 2 events (Insert and Delete)
    #[tokio::test]
    async fn test_broadcast_mixed_ops_with_failed_cas() {
        let (tx, mut rx) = tokio::sync::broadcast::channel(10);

        let entries = vec![
            apply_entry(
                1,
                Command::Insert {
                    key: Bytes::from_static(b"k1"),
                    value: Bytes::from_static(b"v1"),
                },
            ),
            apply_entry(
                2,
                Command::CompareAndSwap {
                    key: Bytes::from_static(b"k2"),
                    expected: Some(Bytes::from_static(b"wrong")),
                    value: Bytes::from_static(b"v2"),
                },
            ),
            apply_entry(
                3,
                Command::Delete {
                    key: Bytes::from_static(b"k3"),
                },
            ),
        ];
        let results = vec![succeeded(1), failed(2), succeeded(3)];

        broadcast_watch_events(&entries, &results, &tx, None);

        let event1 = rx.recv().await.unwrap();
        assert_eq!(event1.key, Bytes::from_static(b"k1"));
        assert_eq!(event1.event_type, WatchEventType::Put as i32);

        let event2 = rx.recv().await.unwrap();
        assert_eq!(event2.key, Bytes::from_static(b"k3"));
        assert_eq!(event2.event_type, WatchEventType::Delete as i32);

        assert!(rx.try_recv().is_err(), "Expected no further events");
    }

    // results[i] aligns with chunk[i] by position, not by ApplyResult.index
    #[tokio::test]
    async fn test_broadcast_cas_results_index_alignment() {
        let (tx, mut rx) = tokio::sync::broadcast::channel(10);

        let entries = vec![
            apply_entry(
                10,
                Command::CompareAndSwap {
                    key: Bytes::from_static(b"key-a"),
                    expected: Some(Bytes::from_static(b"old")),
                    value: Bytes::from_static(b"new-a"),
                },
            ),
            apply_entry(
                11,
                Command::CompareAndSwap {
                    key: Bytes::from_static(b"key-b"),
                    expected: Some(Bytes::from_static(b"old")),
                    value: Bytes::from_static(b"new-b"),
                },
            ),
        ];
        let results = vec![failed(10), succeeded(11)];

        broadcast_watch_events(&entries, &results, &tx, None);

        let event = rx.recv().await.unwrap();
        assert_eq!(event.key, Bytes::from_static(b"key-b"));
        assert_eq!(event.value, Bytes::from_static(b"new-b"));
        assert_eq!(event.event_type, WatchEventType::Put as i32);

        assert!(rx.try_recv().is_err(), "key-a should not emit an event");
    }

    // Noop entries in chunk produce no watch events
    #[tokio::test]
    async fn test_broadcast_noop_produces_no_event() {
        let (tx, mut rx) = tokio::sync::broadcast::channel(10);

        let entry = apply_entry(1, Command::Noop);
        broadcast_watch_events(&[entry], &[succeeded(1)], &tx, None);

        assert!(rx.try_recv().is_err(), "Noop must not emit a watch event");
    }

    /// Command::Batch with multiple Insert ops must broadcast one Put event per key.
    ///
    /// # Purpose
    /// Batch is an atomic write of multiple ops. Each BatchOp::Insert must independently
    /// produce a watch event so subscribers watching individual keys are notified.
    /// This mirrors test_broadcast_insert_event but for the Batch command path.
    ///
    /// # Criteria
    /// - Command::Batch with 2 Insert ops: (k1 → v1), (k2 → v2)
    /// - apply succeeds for the batch entry
    ///
    /// # Expected
    /// - broadcast channel receives exactly 2 Put events
    /// - event 1: key=k1, value=v1, event_type=Put
    /// - event 2: key=k2, value=v2, event_type=Put
    /// - no extra events
    #[tokio::test]
    async fn test_broadcast_batch_insert_ops_each_produce_put_event() {
        let (tx, mut rx) = tokio::sync::broadcast::channel(10);

        let entry = apply_entry(
            1,
            Command::Batch {
                ops: vec![
                    BatchOp::Insert {
                        key: Bytes::from_static(b"k1"),
                        value: Bytes::from_static(b"v1"),
                    },
                    BatchOp::Insert {
                        key: Bytes::from_static(b"k2"),
                        value: Bytes::from_static(b"v2"),
                    },
                ],
            },
        );

        broadcast_watch_events(&[entry], &[succeeded(1)], &tx, None);

        let event1 = rx.recv().await.unwrap();
        assert_eq!(event1.key, Bytes::from_static(b"k1"));
        assert_eq!(event1.value, Bytes::from_static(b"v1"));
        assert_eq!(event1.event_type, WatchEventType::Put as i32);

        let event2 = rx.recv().await.unwrap();
        assert_eq!(event2.key, Bytes::from_static(b"k2"));
        assert_eq!(event2.value, Bytes::from_static(b"v2"));
        assert_eq!(event2.event_type, WatchEventType::Put as i32);

        assert!(rx.try_recv().is_err(), "Expected no further events");
    }

    /// Command::Batch with multiple Delete ops must broadcast one Delete event per key.
    ///
    /// # Purpose
    /// Mirrors test_broadcast_batch_insert_ops_each_produce_put_event for the Delete path.
    /// Each BatchOp::Delete must produce a Delete watch event with the correct key.
    ///
    /// # Criteria
    /// - Command::Batch with 2 Delete ops: keys k1, k2
    /// - apply succeeds for the batch entry
    ///
    /// # Expected
    /// - broadcast channel receives exactly 2 Delete events
    /// - event 1: key=k1, event_type=Delete
    /// - event 2: key=k2, event_type=Delete
    /// - no extra events
    #[tokio::test]
    async fn test_broadcast_batch_delete_ops_each_produce_delete_event() {
        let (tx, mut rx) = tokio::sync::broadcast::channel(10);

        let entry = apply_entry(
            1,
            Command::Batch {
                ops: vec![
                    BatchOp::Delete {
                        key: Bytes::from_static(b"k1"),
                    },
                    BatchOp::Delete {
                        key: Bytes::from_static(b"k2"),
                    },
                ],
            },
        );

        broadcast_watch_events(&[entry], &[succeeded(1)], &tx, None);

        let event1 = rx.recv().await.unwrap();
        assert_eq!(event1.key, Bytes::from_static(b"k1"));
        assert_eq!(event1.value, Bytes::new());
        assert_eq!(event1.event_type, WatchEventType::Delete as i32);

        let event2 = rx.recv().await.unwrap();
        assert_eq!(event2.key, Bytes::from_static(b"k2"));
        assert_eq!(event2.value, Bytes::new());
        assert_eq!(event2.event_type, WatchEventType::Delete as i32);

        assert!(rx.try_recv().is_err(), "Expected no further events");
    }

    /// Command::Batch with mixed Insert and Delete ops produces events in op order.
    ///
    /// # Purpose
    /// Op ordering within a batch must be preserved in the broadcast stream.
    /// Subscribers may rely on event order to reconstruct final state correctly
    /// (e.g., insert k1, then delete k1 must not arrive reversed).
    ///
    /// # Criteria
    /// - Command::Batch: [Insert(k1=v1), Delete(k2), Insert(k3=v3)]
    /// - apply succeeds for the batch entry
    ///
    /// # Expected
    /// - broadcast channel receives exactly 3 events in order: Put(k1=v1), Delete(k2), Put(k3=v3)
    /// - no reordering, no missing events
    #[tokio::test]
    async fn test_broadcast_batch_mixed_ops_events_preserve_order() {
        let (tx, mut rx) = tokio::sync::broadcast::channel(10);

        let entry = apply_entry(
            1,
            Command::Batch {
                ops: vec![
                    BatchOp::Insert {
                        key: Bytes::from_static(b"k1"),
                        value: Bytes::from_static(b"v1"),
                    },
                    BatchOp::Delete {
                        key: Bytes::from_static(b"k2"),
                    },
                    BatchOp::Insert {
                        key: Bytes::from_static(b"k3"),
                        value: Bytes::from_static(b"v3"),
                    },
                ],
            },
        );

        broadcast_watch_events(&[entry], &[succeeded(1)], &tx, None);

        let event1 = rx.recv().await.unwrap();
        assert_eq!(event1.key, Bytes::from_static(b"k1"));
        assert_eq!(event1.value, Bytes::from_static(b"v1"));
        assert_eq!(event1.event_type, WatchEventType::Put as i32);

        let event2 = rx.recv().await.unwrap();
        assert_eq!(event2.key, Bytes::from_static(b"k2"));
        assert_eq!(event2.value, Bytes::new());
        assert_eq!(event2.event_type, WatchEventType::Delete as i32);

        let event3 = rx.recv().await.unwrap();
        assert_eq!(event3.key, Bytes::from_static(b"k3"));
        assert_eq!(event3.value, Bytes::from_static(b"v3"));
        assert_eq!(event3.event_type, WatchEventType::Put as i32);

        assert!(rx.try_recv().is_err(), "Expected no further events");
    }
}

// =============================================================================
// #379: prev_kv — apply_chunk integration with prev_kv_watcher_count
// =============================================================================

#[cfg(feature = "watch")]
mod prev_kv_apply_tests {
    use std::sync::Arc;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use bytes::Bytes;
    use d_engine_proto::client::WriteCommand;
    use d_engine_proto::client::write_command::Insert;
    use d_engine_proto::client::write_command::Operation;
    use d_engine_proto::common::Entry;
    use d_engine_proto::common::EntryPayload;
    use d_engine_proto::common::entry_payload::Payload;
    use prost::Message;

    use super::*;
    use crate::ApplyResult;
    use crate::MockSnapshotPolicy;
    use crate::MockStateMachine;
    use crate::MockTypeConfig;
    use crate::test_utils::snapshot_config;

    fn insert_entry(
        index: u64,
        key: &[u8],
        value: &[u8],
    ) -> Entry {
        let write_cmd = WriteCommand {
            operation: Some(Operation::Insert(Insert {
                key: Bytes::copy_from_slice(key),
                value: Bytes::copy_from_slice(value),
            })),
        };
        let mut buf = Vec::new();
        write_cmd.encode(&mut buf).unwrap();
        Entry {
            index,
            term: 1,
            payload: Some(EntryPayload {
                payload: Some(Payload::Command(Bytes::from(buf))),
            }),
        }
    }

    /// #379 P5: When prev_kv_watcher_count == 0, apply_chunk must NOT call
    /// state_machine.get() at all.  The mock will panic if get() is called.
    ///
    /// This validates the performance optimization: zero extra RocksDB reads
    /// when no watcher has opted in to prev_kv.
    #[tokio::test]
    async fn test_apply_chunk_skips_get_when_no_prev_kv_watchers() {
        let mut sm = MockStateMachine::new();
        sm.expect_apply_chunk().returning(|_| {
            Ok(vec![ApplyResult {
                index: 1,
                succeeded: true,
            }])
        });
        // DO NOT set up expect_get() → mockall panics if get() is called unexpectedly

        let (tx, _rx) = tokio::sync::broadcast::channel(10);
        let prev_kv_count = Arc::new(AtomicUsize::new(0)); // no prev_kv watchers

        let (_handler, writer) = new_reader_writer_pair::<MockTypeConfig>(
            1,
            0,
            Arc::new(sm),
            std::path::PathBuf::from("/tmp/test_skip_get_when_no_prev_kv"),
            snapshot_config(std::path::PathBuf::from(
                "/tmp/test_skip_get_when_no_prev_kv",
            )),
            MockSnapshotPolicy::new(),
            Some(tx),
            prev_kv_count,
        );

        let entry = insert_entry(1, b"k", b"v");
        writer.apply_chunk(vec![entry]).await.unwrap();
        // If get() were called, mockall would have panicked above.
    }

    /// #379 P6: When prev_kv_watcher_count > 0, apply_chunk reads the old value
    /// from the state machine and includes it in the broadcast WatchResponse.
    ///
    /// This validates the end-to-end prev_kv path: state machine read → broadcast event.
    #[tokio::test]
    async fn test_apply_chunk_reads_and_broadcasts_prev_value_when_count_nonzero() {
        let mut sm = MockStateMachine::new();
        sm.expect_apply_chunk().returning(|_| {
            Ok(vec![ApplyResult {
                index: 1,
                succeeded: true,
            }])
        });
        // Expect exactly one get() call for the insert key
        sm.expect_get().times(1).returning(|_| Ok(Some(Bytes::from("old_val"))));

        let (tx, mut rx) = tokio::sync::broadcast::channel(10);
        let prev_kv_count = Arc::new(AtomicUsize::new(1)); // one prev_kv watcher active

        let (_handler, writer) = new_reader_writer_pair::<MockTypeConfig>(
            1,
            0,
            Arc::new(sm),
            std::path::PathBuf::from("/tmp/test_reads_prev_value_when_nonzero"),
            snapshot_config(std::path::PathBuf::from(
                "/tmp/test_reads_prev_value_when_nonzero",
            )),
            MockSnapshotPolicy::new(),
            Some(tx),
            prev_kv_count,
        );

        let entry = insert_entry(1, b"k", b"new_val");
        writer.apply_chunk(vec![entry]).await.unwrap();

        let event = rx.recv().await.expect("expected broadcast event");
        assert_eq!(
            event.prev_value,
            Bytes::from("old_val"),
            "broadcast event must carry the prev_value read before apply"
        );
        assert_eq!(event.value, Bytes::from("new_val"));
    }

    /// #379 P6b: After the last prev_kv watcher unregisters (count drops to 0),
    /// apply_chunk must NOT call state_machine.get() on the next apply.
    ///
    /// Tests the dynamic 1→0 transition: first apply with count=1 calls get()
    /// exactly once; then count is set to 0 and second apply must NOT call get().
    #[tokio::test]
    async fn test_apply_chunk_stops_reading_prev_value_after_count_drops_to_zero() {
        let mut sm = MockStateMachine::new();
        sm.expect_apply_chunk().times(2).returning(|_| {
            Ok(vec![ApplyResult {
                index: 1,
                succeeded: true,
            }])
        });
        // Expect exactly one get(): during the first apply (count=1).
        // The second apply (count=0) must not call get().
        // mockall verifies `times(1)` at drop — fails if called 0 or 2 times.
        sm.expect_get().times(1).returning(|_| Ok(Some(Bytes::from("old"))));

        let (tx, _rx) = tokio::sync::broadcast::channel(10);
        let prev_kv_count = Arc::new(AtomicUsize::new(1)); // one prev_kv watcher active

        let (_handler, writer) = new_reader_writer_pair::<MockTypeConfig>(
            1,
            0,
            Arc::new(sm),
            std::path::PathBuf::from("/tmp/test_stops_reading_after_count_zero"),
            snapshot_config(std::path::PathBuf::from(
                "/tmp/test_stops_reading_after_count_zero",
            )),
            MockSnapshotPolicy::new(),
            Some(tx),
            prev_kv_count.clone(),
        );

        // First apply: count=1 → get() is called
        let entry1 = insert_entry(1, b"k", b"v1");
        writer.apply_chunk(vec![entry1]).await.unwrap();

        // Simulate last prev_kv watcher unregistering
        prev_kv_count.store(0, Ordering::SeqCst);

        // Second apply: count=0 → get() must NOT be called
        let entry2 = insert_entry(2, b"k", b"v2");
        writer.apply_chunk(vec![entry2]).await.unwrap();
        // mockall verifies on drop: exactly 1 get() call was made
    }
}

fn writer_with_mock_state_machine(
    sm: MockStateMachine,
    root: &Path,
) -> (
    DefaultStateMachineHandler<MockTypeConfig>,
    DefaultStateMachineWriter<MockTypeConfig>,
) {
    new_reader_writer_pair::<MockTypeConfig>(
        1,
        0,
        Arc::new(sm),
        root.to_path_buf(),
        snapshot_config(root.to_path_buf()),
        MockSnapshotPolicy::new(),
        None,
        Arc::new(AtomicUsize::new(0)),
    )
}

/// Mock state machine whose `last_applied()` is `before` until the export runs and `after` once it
/// has, and whose export reports `exported`.
fn mock_sm_applying_during_export(
    before: u64,
    after: u64,
    exported: u64,
) -> MockStateMachine {
    let position = Arc::new(std::sync::atomic::AtomicU64::new(before));
    let mut sm = MockStateMachine::new();
    let reader = position.clone();
    sm.expect_last_applied().returning(move || LogId {
        index: reader.load(std::sync::atomic::Ordering::SeqCst),
        term: 2,
    });
    sm.expect_generate_snapshot_data().returning(move |path| {
        fs::create_dir_all(&path).unwrap();
        fs::write(path.join("data.bin"), b"state").unwrap();
        // Entries keep being applied while the export runs.
        position.store(after, std::sync::atomic::Ordering::SeqCst);
        Ok(LogId {
            index: exported,
            term: 2,
        })
    });
    sm
}

/// Orders service: the node applies entries 10..=12 while its state machine exports, and the export
/// holds everything up to entry 11.
///
/// Purpose: the snapshot is labelled with the position the state machine reports for what it
/// exported (11), not with the position the engine saw before the export started (10), which would
/// make the label older than the data.
#[tokio::test]
async fn test_capture_local_snapshot_is_labelled_with_the_position_the_state_machine_exported() {
    let temp_dir = tempfile::tempdir().unwrap();
    let sm = mock_sm_applying_during_export(10, 12, 11);
    let (_handler, writer) = writer_with_mock_state_machine(sm, temp_dir.path());

    let captured = writer.capture_local_snapshot().await.unwrap();

    assert_eq!(
        captured.metadata.last_included,
        Some(LogId { index: 11, term: 2 })
    );
}

/// The state machine reports an export at entry 7 although the node had applied up to 10 before the
/// export started.
///
/// Purpose: a position older than anything the node applied cannot describe an export made now, so
/// the snapshot is rejected and its directory removed; the node keeps running.
#[tokio::test]
async fn test_capture_local_snapshot_rejects_a_position_before_the_export_started() {
    let temp_dir = tempfile::tempdir().unwrap();
    let sm = mock_sm_applying_during_export(10, 12, 7);
    let (_handler, writer) = writer_with_mock_state_machine(sm, temp_dir.path());

    let result = writer.capture_local_snapshot().await;

    assert!(
        result.is_err(),
        "a position before the export started must be rejected"
    );
    assert!(
        std::fs::read_dir(temp_dir.path()).unwrap().next().is_none(),
        "the rejected export must not be left on disk"
    );
}

/// The state machine reports an export at entry 15 although the node had applied only up to 12 when
/// the export finished.
///
/// Purpose: a position the node has not reached yet cannot be right, so the snapshot is rejected
/// and its directory removed.
#[tokio::test]
async fn test_capture_local_snapshot_rejects_a_position_the_node_has_not_reached() {
    let temp_dir = tempfile::tempdir().unwrap();
    let sm = mock_sm_applying_during_export(10, 12, 15);
    let (_handler, writer) = writer_with_mock_state_machine(sm, temp_dir.path());

    let result = writer.capture_local_snapshot().await;

    assert!(
        result.is_err(),
        "a position the node has not reached must be rejected"
    );
    assert!(
        std::fs::read_dir(temp_dir.path()).unwrap().next().is_none(),
        "the rejected export must not be left on disk"
    );
}

/// A leader exports a snapshot for a lagging follower and records the checksum the follower will
/// verify against. The state machine only writes files; it never returns a checksum.
///
/// Purpose: the framework must record the SHA-256 of the exported directory itself. If it did not,
/// followers would verify against a value nobody produced.
#[tokio::test]
#[traced_test]
async fn test_capture_local_snapshot_records_checksum_of_exported_directory() {
    let temp_dir = tempfile::tempdir().unwrap();
    let mut sm = MockStateMachine::new();
    sm.expect_last_applied().returning(|| LogId { index: 10, term: 2 });
    sm.expect_generate_snapshot_data().returning(|path| {
        fs::create_dir_all(path.clone()).unwrap();
        fs::write(path.join("a.bin"), b"alpha").unwrap();
        fs::write(path.join("b.bin"), b"beta").unwrap();
        Ok(LogId { index: 10, term: 2 })
    });
    let (_handler, writer) = writer_with_mock_state_machine(sm, temp_dir.path());

    let captured = writer.capture_local_snapshot().await.unwrap();

    let expected = crate::file_io::compute_checksum_from_folder_path(captured.temp_dir.path())
        .await
        .unwrap();
    assert_eq!(
        captured.metadata.checksum.as_ref(),
        expected.as_ref(),
        "recorded checksum must be the checksum of the exported directory"
    );
    assert!(
        captured.metadata.checksum.iter().any(|&b| b != 0),
        "recorded checksum must not be an all-zero placeholder"
    );
}

/// A follower receives a snapshot whose files do not match the checksum the leader recorded
/// (corrupted or tampered in transit, after the per-chunk crc32 checks passed).
///
/// Purpose: the framework rejects the install and the state machine is never called, so the
/// follower keeps its current state instead of replacing it with bad data.
#[tokio::test]
#[traced_test]
async fn test_install_prepared_snapshot_checksum_mismatch_rejects_without_calling_state_machine() {
    let temp_dir = tempfile::tempdir().unwrap();
    let received = temp_dir.path().join("received");
    fs::create_dir_all(&received).unwrap();
    fs::write(received.join("data.bin"), b"content").unwrap();

    let mut sm = MockStateMachine::new();
    // A node that has applied nothing yet, receiving a snapshot that ends at log 5.
    sm.expect_last_applied().return_const(LogId::default());
    sm.expect_apply_snapshot_from_file().times(0);
    let (_handler, writer) = writer_with_mock_state_machine(sm, temp_dir.path());

    let metadata = SnapshotMetadata {
        last_included: Some(LogId { index: 5, term: 1 }),
        checksum: Bytes::from(vec![0; 32]),
    };
    let err = writer
        .install_prepared_snapshot(metadata, received)
        .await
        .expect_err("a snapshot with a mismatched checksum must be rejected");

    assert!(
        format!("{err:?}").contains("ChecksumMismatch"),
        "expected ChecksumMismatch, got: {err:?}"
    );
}

/// The same follower receives an intact snapshot.
///
/// Purpose: when the checksum matches, the framework hands the directory to the state machine
/// exactly once and returns its result, so the verification does not block valid installs.
#[tokio::test]
#[traced_test]
async fn test_install_prepared_snapshot_matching_checksum_installs_once() {
    let temp_dir = tempfile::tempdir().unwrap();
    let received = temp_dir.path().join("received");
    fs::create_dir_all(&received).unwrap();
    fs::write(received.join("data.bin"), b"content").unwrap();
    let checksum = crate::file_io::compute_checksum_from_folder_path(&received).await.unwrap();

    // A node that has applied nothing yet; installing the snapshot moves it to log 5.
    let position = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let mut sm = MockStateMachine::new();
    let reported = position.clone();
    sm.expect_last_applied().returning(move || LogId {
        index: reported.load(std::sync::atomic::Ordering::SeqCst),
        term: 1,
    });
    let installer = position.clone();
    sm.expect_apply_snapshot_from_file().times(1).returning(move |_, _| {
        installer.store(5, std::sync::atomic::Ordering::SeqCst);
        Ok(())
    });
    let (_handler, writer) = writer_with_mock_state_machine(sm, temp_dir.path());

    let metadata = SnapshotMetadata {
        last_included: Some(LogId { index: 5, term: 1 }),
        checksum: Bytes::copy_from_slice(&checksum),
    };
    let result = writer.install_prepared_snapshot(metadata, received).await.unwrap();

    assert!(
        matches!(result, crate::SnapshotApplyResult::Applied { .. }),
        "expected Applied, got: {result:?}"
    );
}

/// A follower receives a RocksDB-style snapshot (data files in a sub-directory) in which one data
/// file was corrupted after the leader recorded the checksum.
///
/// Purpose: the install must be rejected and the state machine never called. If the checksum only
/// covered top-level files, this corruption would be installed silently.
#[tokio::test]
#[traced_test]
async fn test_install_prepared_snapshot_nested_file_corruption_rejects_without_calling_state_machine()
 {
    let temp_dir = tempfile::tempdir().unwrap();
    let received = temp_dir.path().join("received");
    fs::create_dir_all(received.join("sm")).unwrap();
    fs::write(received.join("sm_metadata.bin"), b"metadata").unwrap();
    fs::write(received.join("sm").join("000008.sst"), b"table-data").unwrap();
    let recorded = crate::file_io::compute_checksum_from_folder_path(&received).await.unwrap();

    // Corrupted in transit, after the checksum was recorded.
    fs::write(received.join("sm").join("000008.sst"), b"table-dat!").unwrap();

    let mut sm = MockStateMachine::new();
    // A node that has applied nothing yet, receiving a snapshot that ends at log 5.
    sm.expect_last_applied().return_const(LogId::default());
    sm.expect_apply_snapshot_from_file().times(0);
    let (_handler, writer) = writer_with_mock_state_machine(sm, temp_dir.path());

    let metadata = SnapshotMetadata {
        last_included: Some(LogId { index: 5, term: 1 }),
        checksum: Bytes::copy_from_slice(&recorded),
    };
    let err = writer
        .install_prepared_snapshot(metadata, received)
        .await
        .expect_err("a snapshot with a corrupted nested file must be rejected");

    assert!(
        format!("{err:?}").contains("ChecksumMismatch"),
        "expected ChecksumMismatch, got: {err:?}"
    );
}

/// Node B has applied up to log 100 and receives a delayed snapshot that ends at log 50.
///
/// Purpose: installing it would roll B back to 50 and lose data. The engine must ignore it and
/// never call the state machine.
#[tokio::test]
#[traced_test]
async fn test_install_prepared_snapshot_older_than_applied_is_ignored_without_calling_state_machine()
 {
    let temp_dir = tempfile::tempdir().unwrap();
    let (dir, metadata) =
        received_snapshot(temp_dir.path(), Some(LogId { index: 50, term: 3 })).await;
    let mut sm = MockStateMachine::new();
    sm.expect_last_applied().return_const(LogId {
        index: 100,
        term: 3,
    });
    sm.expect_apply_snapshot_from_file().times(0);
    let (_handler, writer) = writer_with_mock_state_machine(sm, temp_dir.path());

    let result = writer.install_prepared_snapshot(metadata, dir).await.unwrap();

    assert_eq!(
        result,
        crate::SnapshotApplyResult::IgnoredStale {
            current: LogId {
                index: 100,
                term: 3
            }
        }
    );
}

/// B receives the snapshot it already has (same index, same term).
///
/// Purpose: nothing to install; the state machine is not called.
#[tokio::test]
#[traced_test]
async fn test_install_prepared_snapshot_same_boundary_is_ignored_without_calling_state_machine() {
    let temp_dir = tempfile::tempdir().unwrap();
    let (dir, metadata) = received_snapshot(
        temp_dir.path(),
        Some(LogId {
            index: 100,
            term: 3,
        }),
    )
    .await;
    let mut sm = MockStateMachine::new();
    sm.expect_last_applied().return_const(LogId {
        index: 100,
        term: 3,
    });
    sm.expect_apply_snapshot_from_file().times(0);
    let (_handler, writer) = writer_with_mock_state_machine(sm, temp_dir.path());

    let result = writer.install_prepared_snapshot(metadata, dir).await.unwrap();

    assert_eq!(
        result,
        crate::SnapshotApplyResult::IgnoredDuplicate {
            current: LogId {
                index: 100,
                term: 3
            }
        }
    );
}

/// B is at log 100 of term 3; the snapshot says log 100 belongs to term 4.
///
/// Purpose: two histories disagree about the same log index. That is a serious error, not
/// something to ignore or to overwrite silently. The state machine is not called.
#[tokio::test]
#[traced_test]
async fn test_install_prepared_snapshot_same_index_different_term_is_a_conflict_error() {
    let temp_dir = tempfile::tempdir().unwrap();
    let (dir, metadata) = received_snapshot(
        temp_dir.path(),
        Some(LogId {
            index: 100,
            term: 4,
        }),
    )
    .await;
    let mut sm = MockStateMachine::new();
    sm.expect_last_applied().return_const(LogId {
        index: 100,
        term: 3,
    });
    sm.expect_apply_snapshot_from_file().times(0);
    let (_handler, writer) = writer_with_mock_state_machine(sm, temp_dir.path());

    let err = writer
        .install_prepared_snapshot(metadata, dir)
        .await
        .expect_err("a conflicting boundary must be an error");

    assert!(
        format!("{err:?}").contains("BoundaryConflict"),
        "got: {err:?}"
    );
}

/// Metadata without a boundary cannot be classified as older, equal or newer.
///
/// Purpose: reject it outright instead of guessing, and never call the state machine.
#[tokio::test]
#[traced_test]
async fn test_install_prepared_snapshot_without_boundary_is_rejected() {
    let temp_dir = tempfile::tempdir().unwrap();
    let (dir, metadata) = received_snapshot(temp_dir.path(), None).await;
    let mut sm = MockStateMachine::new();
    sm.expect_last_applied().return_const(LogId {
        index: 100,
        term: 3,
    });
    sm.expect_apply_snapshot_from_file().times(0);
    let (_handler, writer) = writer_with_mock_state_machine(sm, temp_dir.path());

    let result = writer.install_prepared_snapshot(metadata, dir).await;

    assert!(
        result.is_err(),
        "a snapshot without a boundary must be rejected"
    );
}

/// A snapshot that is older than B's state also has a wrong checksum.
///
/// Purpose: the boundary is decided first. A snapshot that would be ignored anyway is not read
/// and hashed (it can be large), and the answer is "ignored", not "corrupt".
#[tokio::test]
#[traced_test]
async fn test_install_prepared_snapshot_stale_is_ignored_before_its_checksum_is_checked() {
    let temp_dir = tempfile::tempdir().unwrap();
    let (dir, mut metadata) =
        received_snapshot(temp_dir.path(), Some(LogId { index: 50, term: 3 })).await;
    metadata.checksum = Bytes::from(vec![0; 32]);
    let mut sm = MockStateMachine::new();
    sm.expect_last_applied().return_const(LogId {
        index: 100,
        term: 3,
    });
    sm.expect_apply_snapshot_from_file().times(0);
    let (_handler, writer) = writer_with_mock_state_machine(sm, temp_dir.path());

    let result = writer.install_prepared_snapshot(metadata, dir).await.unwrap();

    assert!(
        matches!(result, crate::SnapshotApplyResult::IgnoredStale { .. }),
        "got: {result:?}"
    );
}

/// B at log 100 receives a newer snapshot (log 500) and the state machine installs it correctly,
/// including moving its position to 500.
///
/// Purpose: the normal path still works: installed exactly once, reported as applied.
#[tokio::test]
#[traced_test]
async fn test_install_prepared_snapshot_newer_is_installed_once() {
    let temp_dir = tempfile::tempdir().unwrap();
    let (dir, metadata) = received_snapshot(
        temp_dir.path(),
        Some(LogId {
            index: 500,
            term: 3,
        }),
    )
    .await;
    let position = Arc::new(std::sync::atomic::AtomicU64::new(100));
    let mut sm = MockStateMachine::new();
    let reported = position.clone();
    sm.expect_last_applied().returning(move || LogId {
        index: reported.load(std::sync::atomic::Ordering::SeqCst),
        term: 3,
    });
    let installer = position.clone();
    sm.expect_apply_snapshot_from_file().times(1).returning(move |_, _| {
        installer.store(500, std::sync::atomic::Ordering::SeqCst);
        Ok(())
    });
    let (_handler, writer) = writer_with_mock_state_machine(sm, temp_dir.path());

    let result = writer.install_prepared_snapshot(metadata, dir).await.unwrap();

    assert_eq!(
        result,
        crate::SnapshotApplyResult::Applied {
            last_included: LogId {
                index: 500,
                term: 3
            }
        }
    );
}

/// The state machine installs the data but forgets to move its position: it still reports log 100
/// after being given a snapshot that ends at 500.
///
/// Purpose: the engine must notice and fail loudly. Otherwise it would treat B as still at 100
/// and replay logs 101..500 on top of state that already contains them.
#[tokio::test]
#[traced_test]
async fn test_install_prepared_snapshot_state_machine_not_advanced_is_an_error() {
    let temp_dir = tempfile::tempdir().unwrap();
    let (dir, metadata) = received_snapshot(
        temp_dir.path(),
        Some(LogId {
            index: 500,
            term: 3,
        }),
    )
    .await;
    let mut sm = MockStateMachine::new();
    sm.expect_last_applied().return_const(LogId {
        index: 100,
        term: 3,
    });
    sm.expect_apply_snapshot_from_file().times(1).returning(|_, _| Ok(()));
    let (_handler, writer) = writer_with_mock_state_machine(sm, temp_dir.path());

    let result = writer.install_prepared_snapshot(metadata, dir).await;

    assert!(
        result.is_err(),
        "a state machine that did not move to the snapshot's boundary must be reported"
    );
}
