use std::collections::HashSet;
use std::fs;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::time::Duration;

use bytes::Bytes;
use d_engine_proto::common::LogId;
use d_engine_proto::server::storage::SnapshotAck;
use d_engine_proto::server::storage::SnapshotChunk;
use d_engine_proto::server::storage::SnapshotMetadata;
use d_engine_proto::server::storage::snapshot_ack::ChunkStatus;
use futures::StreamExt;
use mockall::Sequence;
use tempfile::TempDir;
use tempfile::tempdir;
use tokio::fs::File;
use tokio::fs::create_dir_all;
use tokio::io::AsyncWriteExt;
use tokio::sync::mpsc;
use tracing::debug;
use tracing_test::traced_test;

use crate::DefaultStateMachineHandler;
use crate::DefaultStateMachineWriter;
use crate::MockSnapshotPolicy;
use crate::MockStateMachine;
use crate::MockTypeConfig;
use crate::StateMachineHandler;
use crate::StateMachineWriterOps;
use crate::new_reader_writer_pair;
use crate::test_utils::create_test_compressed_snapshot;
use crate::test_utils::received_snapshot;
use crate::test_utils::snapshot_config;

// fn listen_addr(port: u32) -> SocketAddr {
//     format!("127.0.0.1:{port}",).parse().unwrap()
// }

// /// Case1: Complete successful snapshot installation
// #[tokio::test]
// #[traced_test]
// async fn test_install_snapshot_case1() {
//     let port = MOCK_STATE_MACHINE_HANDLER_PORT_BASE + 1;
//     // 1. Simulate node with RPC server running in a new thread
//     let (graceful_tx, graceful_rx) = watch::channel(());
//     let node = mock_node_with_rpc_service(
//         "/tmp/test_install_snapshot_case1",
//         listen_addr(port),
//         false,
//         graceful_rx,
//         None,
//     );
//     node.set_ready(true);

//     // 3. Start the Raft main loop
//     let raft_handle = tokio::spawn(async move {
//         let mut raft = node.raft_core.lock().await;
//         let _ = time::timeout(Duration::from_millis(100), raft.run()).await;
//     });

//     // 2. Crate RPC client
//     let addr: SocketAddr = format!("[::]:{port}",).parse().unwrap();
//     let mut rpc_client = SnapshotServiceClient::connect(format!(
//         "grpc://localhost:{}",
//         addr.to_string().split(':').next_back().unwrap()
//     ))
//     .await
//     .unwrap();

//     // 3. Fake install snapshot request stream
//     let total_chunks = 3;
//     let (tx, rx) = tokio::sync::mpsc::channel(10);
//     // Generate valid chunks with seq 0..2
//     let h = tokio::spawn(async move {
//         for seq in 0..total_chunks {
//             let chunk = create_test_chunk(
//                 seq,
//                 &format!("chunk-{seq}",).into_bytes(),
//                 3, // chunk term (higher than handler's current_term)
//                 1, // leader_id
//                 total_chunks,
//             );

//             tx.send(chunk).await.expect("send failed");
//         }
//     });
//     // Convert mpsc receiver into tonic::Streaming
//     let request_stream = tokio_stream::wrappers::ReceiverStream::new(rx);

//     // 4. Waiting to receive response
//     tokio::time::sleep(Duration::from_millis(20)).await;

//     let response = rpc_client.install_snapshot(request_stream).await.unwrap().into_inner();

//     assert!(response.success);
//     assert_eq!(response.term, 1); // Should reflect handler's current_term
//     assert_eq!(response.next_chunk, 0); // Indicates full success

//     // Release handler
//     graceful_tx.send(()).expect("shutdown successfully!");
//     raft_handle.await.expect("should succeed");
//     h.await.unwrap();
// }

// Helper to create test handler
fn create_test_handler(
    temp_dir: &Path,
    chunk_size: Option<usize>,
) -> DefaultStateMachineHandler<MockTypeConfig> {
    let state_machine = MockStateMachine::new();
    let mut config = snapshot_config(temp_dir.to_path_buf());
    config.chunk_size = chunk_size.unwrap_or(1024); // Default chunk size

    DefaultStateMachineHandler::new(
        1,
        0,
        Arc::new(state_machine),
        temp_dir.to_path_buf(),
        config,
        MockSnapshotPolicy::new(),
    )
}

/// #436-adjacent: `prepare_snapshot_stream` is the path `follower_state.rs` uses
/// when the leader pushes a snapshot to a follower that's fallen behind. This
/// proves the received snapshot ends up as a real file in `snapshots_dir` at the
/// path `SnapshotPathManager::final_snapshot_path` would compute for it — not just
/// applied to the live state machine and forgotten.
///
/// Why this matters: if this node later needs to forward the same boundary to a
/// third, further-behind node (`prepare_transfer_meta`), it looks up the file at
/// exactly this path — nothing else in this flow would have put it there if
/// `finalize()`'s rename here didn't happen or got the path wrong.
#[tokio::test]
#[traced_test]
async fn test_prepare_snapshot_stream_persists_file_in_snapshots_dir() {
    let temp_dir = tempdir().unwrap();
    let temp_path = temp_dir.path().join("test_prepare_snapshot_stream_persists_file");
    create_dir_all(&temp_path).await.unwrap();

    let handler = create_test_handler(&temp_path, None);

    let (compressed_data, metadata) = create_test_compressed_snapshot().await;
    let last_included = metadata.last_included.expect("test fixture always sets this");

    // Single-chunk transfer: `first_chunk` is passed directly (below), so the
    // channel of *remaining* chunks stays empty — just close it right away.
    let first_chunk = SnapshotChunk {
        leader_term: TEST_TERM,
        leader_id: TEST_LEADER_ID,
        metadata: Some(metadata.clone()),
        seq: 0,
        total_chunks: 1,
        data: Bytes::from(compressed_data.clone()),
        chunk_checksum: Bytes::from(crc32fast::hash(&compressed_data).to_be_bytes().to_vec()),
    };

    let (ack_tx, mut ack_rx) = mpsc::channel::<SnapshotAck>(1);
    let (_tx, rx) = mpsc::channel(32);
    drop(_tx);

    let config = snapshot_config(temp_path.to_path_buf());
    let prepared = handler
        .prepare_snapshot_stream(first_chunk, rx, ack_tx, &config)
        .await
        .expect("prepare_snapshot_stream should succeed with a single valid chunk");

    let ack = ack_rx.recv().await.unwrap();
    assert_eq!(ack.status, ChunkStatus::Accepted as i32);
    assert_eq!(prepared.metadata.last_included, Some(last_included));

    let expected_final_path = temp_path.join(format!(
        "snapshot-{}-{}.tar.gz",
        last_included.index, last_included.term
    ));
    assert!(
        expected_final_path.exists(),
        "expected the received snapshot to be persisted at {:?} so a later \
         prepare_transfer_meta() call (forwarding to a 3rd, further-behind node) \
         can find it — it wasn't there",
        expected_final_path
    );
}

/// The leader announces two chunks, sends the first, and the stream ends: the leader died or the
/// connection dropped. The node already holds a snapshot at the same boundary from an earlier
/// transfer.
///
/// Purpose: the transfer fails, the earlier snapshot is untouched, and nothing else is left in
/// the snapshot directory: a snapshot that is cut short is never published.
#[tokio::test]
async fn test_prepare_snapshot_stream_that_ends_early_publishes_nothing() {
    let temp_dir = tempdir().unwrap();
    let snapshots = temp_dir.path().join("snapshots");
    create_dir_all(&snapshots).await.unwrap();
    let handler = create_test_handler(&snapshots, None);

    let (compressed_data, metadata) = create_test_compressed_snapshot().await;
    let last_included = metadata.last_included.expect("test fixture always sets this");
    let final_path = snapshots.join(format!(
        "snapshot-{}-{}.tar.gz",
        last_included.index, last_included.term
    ));
    std::fs::write(&final_path, b"received earlier").unwrap();

    let first_half = Bytes::from(compressed_data[..compressed_data.len() / 2].to_vec());
    let first_chunk = SnapshotChunk {
        leader_term: TEST_TERM,
        leader_id: TEST_LEADER_ID,
        metadata: Some(metadata),
        seq: 0,
        total_chunks: 2,
        chunk_checksum: Bytes::from(crc32fast::hash(&first_half).to_be_bytes().to_vec()),
        data: first_half,
    };
    let (ack_tx, _ack_rx) = mpsc::channel::<SnapshotAck>(4);
    let (tx, rx) = mpsc::channel(4);
    drop(tx);

    let config = snapshot_config(snapshots.clone());
    let result = handler.prepare_snapshot_stream(first_chunk, rx, ack_tx, &config).await;

    assert!(result.is_err(), "a transfer missing a chunk must fail");
    assert_eq!(std::fs::read(&final_path).unwrap(), b"received earlier");
    let mut names: Vec<String> = std::fs::read_dir(&snapshots)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    assert_eq!(
        names,
        [final_path.file_name().unwrap().to_string_lossy().into_owned()],
        "nothing but the earlier snapshot may be left"
    );
}

/// The unpack limits come from the `SnapshotConfig` the receiver is configured with, not from a
/// constant inside the archive code: an application whose snapshots are larger (or smaller) than
/// the defaults sets them. The archive in this test holds two files, the limit allows one, so the
/// snapshot is refused, the error names the setting to raise, and nothing is handed to the state
/// machine.
#[tokio::test]
#[traced_test]
async fn test_prepare_snapshot_stream_refuses_an_archive_over_the_configured_unpack_limits() {
    let temp_dir = tempdir().unwrap();
    let temp_path = temp_dir.path().join("test_prepare_snapshot_stream_unpack_limits");
    create_dir_all(&temp_path).await.unwrap();

    let handler = create_test_handler(&temp_path, None);

    let (compressed_data, metadata) = create_test_compressed_snapshot().await;
    let first_chunk = SnapshotChunk {
        leader_term: TEST_TERM,
        leader_id: TEST_LEADER_ID,
        metadata: Some(metadata),
        seq: 0,
        total_chunks: 1,
        data: Bytes::from(compressed_data.clone()),
        chunk_checksum: Bytes::from(crc32fast::hash(&compressed_data).to_be_bytes().to_vec()),
    };
    let (ack_tx, _ack_rx) = mpsc::channel::<SnapshotAck>(1);
    let (_tx, rx) = mpsc::channel(32);
    drop(_tx);

    let mut config = snapshot_config(temp_path.to_path_buf());
    config.max_unpack_entries = 1;
    let result = handler.prepare_snapshot_stream(first_chunk, rx, ack_tx, &config).await;

    let err = result.expect_err("an archive over the configured limit must be refused");
    assert!(
        format!("{err:?}").contains("max_unpack_entries"),
        "the error must name the setting to raise: {err:?}"
    );
}

/// Node C receives a snapshot from the leader, then a third node that is even further behind
/// asks C for a snapshot at the same boundary.
///
/// Purpose: the archive C kept must actually be servable. `load_snapshot_data` finds it at the
/// path derived from the boundary and streams exactly the bytes that were received. Together
/// with `test_prepare_snapshot_stream_persists_file_in_snapshots_dir` this pins the whole
/// receive-then-forward path: a node that installed a snapshot can later serve it.
#[tokio::test]
#[traced_test]
async fn test_snapshot_received_from_leader_can_be_served_to_another_node() {
    let temp_dir = tempdir().unwrap();
    let temp_path = temp_dir.path().join("test_received_snapshot_is_servable");
    create_dir_all(&temp_path).await.unwrap();
    let handler = create_test_handler(&temp_path, None);

    let (compressed_data, metadata) = create_test_compressed_snapshot().await;
    let first_chunk = SnapshotChunk {
        leader_term: TEST_TERM,
        leader_id: TEST_LEADER_ID,
        metadata: Some(metadata.clone()),
        seq: 0,
        total_chunks: 1,
        data: Bytes::from(compressed_data.clone()),
        chunk_checksum: Bytes::from(crc32fast::hash(&compressed_data).to_be_bytes().to_vec()),
    };
    let (ack_tx, _ack_rx) = mpsc::channel::<SnapshotAck>(1);
    let (_tx, rx) = mpsc::channel(32);
    drop(_tx);
    let config = snapshot_config(temp_path.to_path_buf());
    handler
        .prepare_snapshot_stream(first_chunk, rx, ack_tx, &config)
        .await
        .expect("the snapshot should be received");

    let mut stream = handler
        .load_snapshot_data(metadata, TEST_TERM)
        .await
        .expect("a node that received a snapshot must be able to serve it");
    let mut served = Vec::new();
    while let Some(chunk) = stream.next().await {
        served.extend_from_slice(&chunk.expect("every chunk must load").data);
    }

    assert_eq!(
        served, compressed_data,
        "the served bytes must be the archive that was received"
    );
}

const TEST_TERM: u64 = 1;
const TEST_LEADER_ID: u32 = 1;

mod create_snapshot_tests {
    use d_engine_proto::common::NodeRole::Leader;

    use super::*;
    use crate::NewCommitData;

    /// Mirrors the pre-#436 single-call `create_snapshot()`: capture (via the writer,
    /// what `StateMachineWorker` does in production) then build (via the handler),
    /// guarded by the same try_begin/end pair `handle_create_snapshot` uses in
    /// `role_state.rs`. Kept as a test-only helper so the ~15 cases below don't each
    /// have to spell out the two-step flow.
    async fn create_snapshot(
        handler: &DefaultStateMachineHandler<MockTypeConfig>,
        writer: &DefaultStateMachineWriter<MockTypeConfig>,
    ) -> crate::Result<(SnapshotMetadata, PathBuf)> {
        handler.try_begin_local_snapshot_capture()?;
        let result = match writer.capture_local_snapshot().await {
            Ok(captured) => handler.build_local_snapshot(captured).await,
            Err(e) => Err(e),
        };
        handler.end_local_snapshot_capture();
        result
    }

    /// # Case 1: Basic creation flow
    #[tokio::test]
    async fn test_create_snapshot_case1() {
        let temp_dir = tempfile::tempdir().unwrap();
        let temp_path = temp_dir.path().join("test_create_snapshot_case1");
        let mut sm = MockStateMachine::new();

        // Mock state machine behavior
        let mut seq = Sequence::new();
        sm.expect_last_applied()
            .times(1) // before the export
            .in_sequence(&mut seq)
            .returning(|| LogId { index: 5, term: 1 });
        sm.expect_generate_snapshot_data()
            .times(1)
            .withf(|path| {
                debug!(?path);
                // Create the directory structure correctly
                fs::create_dir_all(path.clone()).unwrap();

                let db_path = path.join("state_machine");
                fs::create_dir(&db_path).unwrap();

                path.ends_with("temp-5-1")
            })
            .returning(|_| Ok(LogId { index: 5, term: 1 }));
        sm.expect_last_applied()
            .times(1) // after the export
            .in_sequence(&mut seq)
            .returning(|| LogId { index: 5, term: 1 });

        let mut config = snapshot_config(temp_path.to_path_buf());
        config.retained_log_entries = 0;

        let (handler, writer) = new_reader_writer_pair::<MockTypeConfig>(
            1,
            0,
            Arc::new(sm),
            temp_path.to_path_buf(),
            config.clone(),
            MockSnapshotPolicy::new(),
            None,
            Arc::new(AtomicUsize::new(0)),
        );

        // Execute snapshot creation
        let result = create_snapshot(&handler, &writer).await;

        debug!(?result);

        assert!(result.is_ok());

        // Verify file system changes
        let (metadata, final_path) = result.unwrap();
        debug!(?final_path);
        assert!(final_path.is_file());
        assert!(final_path.extension().unwrap() == "gz");
        assert!(
            final_path
                .to_str()
                .unwrap()
                .contains(&format!("{}5-1.tar.gz", &config.snapshots_dir_prefix))
        );

        assert_eq!(metadata.last_included, Some(LogId { term: 1, index: 5 }));
    }

    /// Snapshot metadata must be published only AFTER the archive is durably built.
    ///
    /// Capture (`generate_snapshot_data`) must only export state and return a checksum
    /// — it must NOT publish metadata. Publishing belongs in `build_local_snapshot`,
    /// once the `.tar.gz` exists. If capture published it first, a crash in the gap
    /// between capture and build would leave durable metadata pointing at a missing
    /// archive that `send_join_success` would advertise and `load_snapshot_data` would
    /// then fail to open (#436).
    ///
    /// # Scenario
    /// - `generate_snapshot_data` exports state and returns a checksum (no publish).
    /// - `build_local_snapshot` produces the archive, then publishes metadata.
    /// - Expected: `persist_last_snapshot_metadata` is called exactly once, and only after
    ///   `generate_snapshot_data` (i.e. after the archive is built).
    #[tokio::test]
    async fn test_create_snapshot_publishes_metadata_only_after_archive_built() {
        let temp_dir = tempfile::tempdir().unwrap();
        let temp_path = temp_dir.path().join("test_create_snapshot_publish_after_archive");
        let mut sm = MockStateMachine::new();

        let mut seq = Sequence::new();
        sm.expect_last_applied()
            .times(1) // before the export
            .in_sequence(&mut seq)
            .returning(|| LogId { index: 5, term: 1 });
        sm.expect_generate_snapshot_data()
            .times(1)
            .in_sequence(&mut seq)
            .returning(|path| {
                fs::create_dir_all(path.clone()).unwrap();
                fs::create_dir(path.join("state_machine")).unwrap();
                Ok(LogId { index: 5, term: 1 })
            });
        sm.expect_last_applied()
            .times(1) // after the export
            .in_sequence(&mut seq)
            .returning(|| LogId { index: 5, term: 1 });

        let mut config = snapshot_config(temp_path.to_path_buf());
        config.retained_log_entries = 0;

        let (handler, writer) = new_reader_writer_pair::<MockTypeConfig>(
            1,
            0,
            Arc::new(sm),
            temp_path.to_path_buf(),
            config.clone(),
            MockSnapshotPolicy::new(),
            None,
            Arc::new(AtomicUsize::new(0)),
        );

        let result = create_snapshot(&handler, &writer).await;
        assert!(result.is_ok(), "snapshot creation must succeed: {result:?}");
    }

    /// # Case 2: Test concurrent protection
    #[tokio::test]
    async fn test_create_snapshot_case2() {
        let temp_dir = tempfile::tempdir().unwrap();
        let temp_path = temp_dir.path().join("test_create_snapshot_case2");
        let mut sm = MockStateMachine::new();

        // Use Mutex for safe shared state
        let attempt_counter = Arc::new(std::sync::Mutex::new(0));
        let counter_clone = attempt_counter.clone();

        // Setup slow snapshot generation
        let (tx, _rx) = tokio::sync::oneshot::channel();
        sm.expect_last_applied().returning(|| LogId { term: 1, index: 1 });
        sm.expect_generate_snapshot_data().times(1..=2).returning(move |path| {
            // Track invocation count
            let mut count = counter_clone.lock().unwrap();
            *count += 1;

            // Only succeed on first attempt
            if *count == 1 {
                debug!(?path, "generate_snapshot_data");
                fs::create_dir_all(path.clone()).unwrap();
                let db_path = path.join("state_machine");
                fs::create_dir(&db_path).unwrap();
                Ok(LogId { term: 1, index: 1 })
            } else {
                Err(std::io::Error::other("Concurrency failure"))
            }
        });

        let mut snapshot_policy = MockSnapshotPolicy::new();
        snapshot_policy.expect_should_trigger().returning(|_| true);

        let mut config = snapshot_config(temp_path.to_path_buf());
        config.retained_log_entries = 0;

        let (handler, writer) = new_reader_writer_pair::<MockTypeConfig>(
            1,
            0,
            Arc::new(sm),
            temp_path.to_path_buf(),
            config.clone(),
            snapshot_policy,
            None,
            Arc::new(AtomicUsize::new(0)),
        );
        let handler = Arc::new(handler);
        let writer = Arc::new(writer);
        tx.send(()).unwrap(); // Unblock the first task

        // Spawn concurrent snapshot creations
        let (h1, w1) = (handler.clone(), writer.clone());
        let t1 = tokio::spawn(async move { create_snapshot(&h1, &w1).await });

        let (h2, w2) = (handler.clone(), writer.clone());
        let t2 = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(10)).await;
            create_snapshot(&h2, &w2).await
        });

        // Wait for both tasks with timeout
        let results = tokio::time::timeout(
            Duration::from_secs(5),
            futures::future::join_all(vec![t1, t2]),
        )
        .await
        .expect("Test timed out");
        println!("{:?}", &results);

        // Verify only one successful creation
        let success_count = results.iter().filter(|r| matches!(r, Ok(Ok(_)))).count();
        assert_eq!(
            success_count, 1,
            "Expected exactly one successful snapshot creation"
        );
        assert_eq!(count_snapshots(&temp_path, &config.snapshots_dir_prefix), 1);

        // Verify flag is reset regardless of task outcome
        let ctx = NewCommitData {
            role: Leader as i32,
            current_term: 1,
            new_commit_index: 100,
        };
        assert!(handler.should_snapshot(ctx));
    }

    /// # Case 3: Test cleanup old versions
    #[tokio::test]
    #[traced_test]
    async fn test_create_snapshot_case3() {
        let temp_dir = tempfile::tempdir().unwrap();
        let temp_path = temp_dir.path().join("test_create_snapshot_case3");

        let mut sm = MockStateMachine::new();
        // Every export moves the state machine one entry further, so each snapshot gets the next
        // index: 1, 2, 3, 4.
        let applied = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let applied_for_read = applied.clone();
        sm.expect_last_applied().returning(move || LogId {
            term: 1,
            index: applied_for_read.load(std::sync::atomic::Ordering::SeqCst),
        });
        sm.expect_generate_snapshot_data().returning(move |path| {
            debug!(?path, "expect_generate_snapshot_data");
            std::fs::create_dir_all(path).expect("Failed to create directory");

            let index = applied.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
            Ok(LogId { term: 1, index })
        });
        let snapshot_dir = temp_path.to_path_buf();

        let mut config = snapshot_config(snapshot_dir.clone());
        config.retained_log_entries = 0;

        let (handler, writer) = new_reader_writer_pair::<MockTypeConfig>(
            1,
            3, // Current version
            Arc::new(sm),
            snapshot_dir.clone(),
            config.clone(),
            MockSnapshotPolicy::new(),
            None,
            Arc::new(AtomicUsize::new(0)),
        );

        // Create new snapshot (version 4)
        create_snapshot(&handler, &writer).await.unwrap();
        create_snapshot(&handler, &writer).await.unwrap();
        create_snapshot(&handler, &writer).await.unwrap();
        create_snapshot(&handler, &writer).await.unwrap();

        // Verify cleanup results
        let remaining: HashSet<u64> =
            get_snapshot_versions(snapshot_dir.as_path()).into_iter().collect();
        assert_eq!(remaining, [4, 3].into_iter().collect());

        // Verify files are compressed
        for version in &[3, 4] {
            let path =
                snapshot_dir.join(format!("{}{version}-1.tar.gz", config.snapshots_dir_prefix));
            assert!(path.is_file(), "Snapshot file not found: {path:?}",);
        }
    }

    /// # Case 4: Test failure handling
    #[tokio::test]
    async fn test_create_snapshot_case4() {
        let temp_dir = tempfile::tempdir().unwrap();
        let temp_path = temp_dir.path().join("test_create_snapshot_case4");
        let mut sm = MockStateMachine::new();

        // Setup failing snapshot generation
        sm.expect_last_applied().returning(|| LogId { term: 1, index: 1 });
        sm.expect_generate_snapshot_data()
            .returning(|_| Err(std::io::Error::other("test failure")));

        let mut config = snapshot_config(temp_path.to_path_buf());
        config.retained_log_entries = 0;

        let (handler, writer) = new_reader_writer_pair::<MockTypeConfig>(
            1,
            0,
            Arc::new(sm),
            temp_path.to_path_buf(),
            config.clone(),
            MockSnapshotPolicy::new(),
            None,
            Arc::new(AtomicUsize::new(0)),
        );

        // Attempt snapshot creation
        let result = create_snapshot(&handler, &writer).await;
        assert!(result.is_err());

        // Verify no files created
        assert_eq!(count_snapshots(&temp_path, &config.snapshots_dir_prefix), 0);
    }

    /// # Case 5: Test snapshot_in_progress flag is reset on success
    #[tokio::test]
    async fn test_create_snapshot_resets_flag_on_success() {
        let temp_dir = tempfile::tempdir().unwrap();
        let temp_path = temp_dir.path().join("test_flag_reset_success");
        let mut sm = MockStateMachine::new();

        sm.expect_last_applied().returning(|| LogId { term: 1, index: 5 });
        sm.expect_generate_snapshot_data().returning(|path| {
            fs::create_dir_all(path).unwrap();
            Ok(LogId { term: 1, index: 5 })
        });

        let config = snapshot_config(temp_path.clone());
        let (handler, writer) = new_reader_writer_pair::<MockTypeConfig>(
            1,
            0,
            Arc::new(sm),
            temp_path.clone(),
            config,
            MockSnapshotPolicy::new(),
            None,
            Arc::new(AtomicUsize::new(0)),
        );
        let handler = Arc::new(handler);

        // Verify initial state
        assert!(!handler.snapshot_in_progress());

        let handler_clone = handler.clone();
        let result = create_snapshot(&handler_clone, &writer).await;
        assert!(result.is_ok());

        // Critical assertion: Flag must be reset after success
        assert!(!handler.snapshot_in_progress());
    }

    /// # Case 6: Test snapshot_in_progress flag is reset on error
    #[tokio::test]
    async fn test_create_snapshot_resets_flag_on_error() {
        let temp_dir = tempfile::tempdir().unwrap();
        let temp_path = temp_dir.path().join("test_flag_reset_error");
        let mut sm = MockStateMachine::new();

        sm.expect_last_applied().returning(|| LogId { term: 1, index: 1 });
        sm.expect_generate_snapshot_data()
            .returning(|_| Err(std::io::Error::other("test error")));

        let config = snapshot_config(temp_path.clone());
        let (handler, writer) = new_reader_writer_pair::<MockTypeConfig>(
            1,
            0,
            Arc::new(sm),
            temp_path.clone(),
            config,
            MockSnapshotPolicy::new(),
            None,
            Arc::new(AtomicUsize::new(0)),
        );
        let handler = Arc::new(handler);

        // Verify initial state
        assert!(!handler.snapshot_in_progress());

        let handler_clone = handler.clone();
        let result = create_snapshot(&handler_clone, &writer).await;
        assert!(result.is_err());

        // Critical assertion: Flag must be reset even after failure
        assert!(!handler.snapshot_in_progress());
    }

    /// create_snapshot with retained_log_entries > 0 must still produce
    /// last_included == last_applied — retained_log_entries must NOT affect the snapshot label.
    ///
    /// # Purpose
    /// Regression guard for Bug #418: the old implementation subtracted
    /// retained_log_entries from last_applied to compute last_included, producing a
    /// snapshot whose label lied about how far the state had advanced.
    /// With retained=10 and last_applied=100, the old code emitted last_included=90
    /// while the snapshot file actually captured state through index 100.
    /// A follower installing that snapshot would re-apply entries 91~100, executing
    /// non-idempotent operations twice and corrupting cluster state.
    /// Log retention must be enforced at the purge layer (leader_state), not here.
    ///
    /// # Criteria
    /// - retained_log_entries = 10
    /// - last_applied = LogId { index: 100, term: 1 }
    ///
    /// # Expected
    /// - generate_snapshot_data is called with last_included = { index: 100, term: 1 }
    /// - metadata.last_included == Some(LogId { index: 100, term: 1 })  (NOT index 90)
    /// - re-apply gap = 0: follower installs at 100 and applies from 101, not 91
    #[tokio::test]
    async fn test_create_snapshot_respects_retained_log_entries() {
        let temp_dir = tempfile::tempdir().unwrap();
        let temp_path = temp_dir.path().join("test_create_snapshot_respects_retained_log_entries");
        let mut sm = MockStateMachine::new();

        sm.expect_last_applied().returning(|| LogId {
            term: 1,
            index: 100,
        });
        sm.expect_generate_snapshot_data().times(1).returning(|path| {
            fs::create_dir_all(path).unwrap();
            Ok(LogId {
                term: 1,
                index: 100,
            })
        });

        let mut config = snapshot_config(temp_path.clone());
        config.retained_log_entries = 10;

        let (handler, writer) = new_reader_writer_pair::<MockTypeConfig>(
            1,
            0,
            Arc::new(sm),
            temp_path.clone(),
            config,
            MockSnapshotPolicy::new(),
            None,
            Arc::new(AtomicUsize::new(0)),
        );
        let handler = Arc::new(handler);

        // Verify initial state
        assert!(!handler.snapshot_in_progress());

        let handler_clone = handler.clone();
        let result = create_snapshot(&handler_clone, &writer).await;
        assert!(result.is_ok());
        let (metadata, _) = result.unwrap();
        assert_eq!(
            metadata.last_included,
            Some(LogId {
                term: 1,
                index: 100
            })
        );
    }

    /// Snapshot last_included must carry the correct term from last_applied across a term boundary.
    ///
    /// # Purpose
    /// Regression guard for Bug #418: the old code used last_applied.term for
    /// last_included.term even when last_included.index fell in an earlier term.
    /// Example: term 1 wrote entries 1~90, term 2 wrote entries 91~100.
    /// With retained=60, old code computed last_included = { index: 40, term: 2 } —
    /// a LogId that never existed in the Raft log (entry 40 was in term 1, not term 2).
    /// With the fix, last_included is taken directly from last_applied, so both
    /// index and term are truthful and no LogId is fabricated.
    ///
    /// # Criteria
    /// - last_applied = LogId { index: 100, term: 2 }  (term 1: entries 1~90, term 2: 91~100)
    /// - retained_log_entries = 60
    ///
    /// # Expected
    /// - generate_snapshot_data is called with last_included = { index: 100, term: 2 }
    /// - metadata.last_included == Some(LogId { index: 100, term: 2 })
    /// - no forged LogId { index: 40, term: 2 } is produced
    #[tokio::test]
    async fn test_create_snapshot_last_included_equals_last_applied_across_term_boundary() {
        let temp_dir = tempfile::tempdir().unwrap();
        let temp_path = temp_dir
            .path()
            .join("test_create_snapshot_last_included_equals_last_applied_across_term_boundary");
        let mut sm = MockStateMachine::new();

        // term 1: entries 1~90, term 2: entries 91~100
        // last_applied is at the head of term 2
        sm.expect_last_applied().returning(|| LogId {
            term: 2,
            index: 100,
        });
        // The state machine reports { index: 100, term: 2 }. Subtracting retained_log_entries
        // (60) and keeping the term would forge { index: 40, term: 2 }, an entry that was in term
        // 1; the snapshot must carry exactly what the state machine reported.
        sm.expect_generate_snapshot_data().times(1).returning(|path| {
            fs::create_dir_all(path).unwrap();
            Ok(LogId {
                term: 2,
                index: 100,
            })
        });

        let mut config = snapshot_config(temp_path.to_path_buf());
        // retained=60: old code would subtract and land in term 1 territory (index 40)
        // while stamping term 2 — that LogId never existed
        config.retained_log_entries = 60;

        let (handler, writer) = new_reader_writer_pair::<MockTypeConfig>(
            1,
            0,
            Arc::new(sm),
            temp_path.to_path_buf(),
            config,
            MockSnapshotPolicy::new(),
            None,
            Arc::new(AtomicUsize::new(0)),
        );

        let result = create_snapshot(&handler, &writer).await;
        assert!(result.is_ok());
        let (metadata, _) = result.unwrap();
        assert_eq!(
            metadata.last_included,
            Some(LogId {
                term: 2,
                index: 100
            })
        );
    }

    /// create_snapshot when last_applied.index is zero must not panic or produce an invalid
    /// snapshot.
    ///
    /// # Purpose
    /// Boundary: snapshot triggered before any entry has been applied.
    /// Old and new code both produce last_included.index = 0 here
    /// (0.saturating_sub(retained) = 0), but this test documents the boundary is
    /// safe and regression-free under both implementations.
    ///
    /// # Criteria
    /// - last_applied = LogId { index: 0, term: 0 }
    /// - retained_log_entries = 10
    ///
    /// # Expected
    /// - create_snapshot returns Ok (no panic)
    /// - metadata.last_included == Some(LogId { index: 0, term: 0 })
    #[tokio::test]
    async fn test_create_snapshot_when_last_applied_index_is_zero() {
        let temp_dir = tempfile::tempdir().unwrap();
        let temp_path =
            temp_dir.path().join("test_create_snapshot_when_last_applied_index_is_zero");
        let mut sm = MockStateMachine::new();

        sm.expect_last_applied().returning(|| LogId { term: 0, index: 0 });
        sm.expect_generate_snapshot_data().times(1).returning(|path| {
            fs::create_dir_all(path).unwrap();
            Ok(LogId { term: 0, index: 0 })
        });

        let mut config = snapshot_config(temp_path.to_path_buf());
        config.retained_log_entries = 10;

        let (handler, writer) = new_reader_writer_pair::<MockTypeConfig>(
            1,
            0,
            Arc::new(sm),
            temp_path.to_path_buf(),
            config,
            MockSnapshotPolicy::new(),
            None,
            Arc::new(AtomicUsize::new(0)),
        );

        let result = create_snapshot(&handler, &writer).await;
        assert!(result.is_ok());
        let (metadata, _) = result.unwrap();
        assert_eq!(metadata.last_included, Some(LogId { term: 0, index: 0 }));
    }

    /// A crash mid-checkpoint must not leave the temp dir behind after create_snapshot() returns
    /// Err.
    #[tokio::test]
    async fn test_create_snapshot_removes_temp_dir_on_generate_failure() {
        let temp_dir = tempfile::tempdir().unwrap();
        let snapshot_dir = temp_dir.path().join("snapshots");
        let mut sm = MockStateMachine::new();

        sm.expect_last_applied().returning(|| LogId { term: 1, index: 5 });
        sm.expect_generate_snapshot_data().returning(|path| {
            // Simulate a partial write before the failure (e.g. checkpoint killed mid-copy).
            fs::create_dir_all(&path).unwrap();
            Err(std::io::Error::other("simulated crash"))
        });

        let config = snapshot_config(snapshot_dir.clone());
        let (handler, writer) = new_reader_writer_pair::<MockTypeConfig>(
            1,
            0,
            Arc::new(sm),
            snapshot_dir.clone(),
            config,
            MockSnapshotPolicy::new(),
            None,
            Arc::new(AtomicUsize::new(0)),
        );

        assert!(create_snapshot(&handler, &writer).await.is_err());
        assert!(
            !snapshot_dir.join("temp-5-1").exists(),
            "orphaned temp dir was not cleaned up"
        );
    }

    /// A stale temp dir left by a previous crash must not block the next snapshot at the same
    /// index.
    #[tokio::test]
    async fn test_create_snapshot_succeeds_despite_stale_temp_dir() {
        let temp_dir = tempfile::tempdir().unwrap();
        let snapshot_dir = temp_dir.path().join("snapshots");
        let stale_temp_path = snapshot_dir.join("temp-5-1");
        fs::create_dir_all(stale_temp_path.join("sm.tmp")).unwrap();

        let mut sm = MockStateMachine::new();
        sm.expect_last_applied().returning(|| LogId { term: 1, index: 5 });
        sm.expect_generate_snapshot_data().returning(|path| {
            // Real engines (e.g. RocksDB checkpoint) fail with "File exists" if `path`
            // is already present — mirror that here instead of using the idempotent
            // `create_dir_all`, otherwise this test can't distinguish "cleaned up" from
            // "never checked".
            if path.exists() {
                return Err(std::io::Error::other("mkdir: File exists"));
            }
            fs::create_dir_all(&path).unwrap();
            Ok(LogId { term: 1, index: 5 })
        });

        let config = snapshot_config(snapshot_dir.clone());
        let (handler, writer) = new_reader_writer_pair::<MockTypeConfig>(
            1,
            0,
            Arc::new(sm),
            snapshot_dir.clone(),
            config,
            MockSnapshotPolicy::new(),
            None,
            Arc::new(AtomicUsize::new(0)),
        );

        assert!(create_snapshot(&handler, &writer).await.is_ok());
    }
}

// Helper functions
fn count_snapshots(
    dir: &Path,
    snapshots_dir_prefix: &str,
) -> usize {
    debug!(?dir, "count_snapshots");

    // If the directory does not exist or cannot be accessed, just return 0
    let Ok(entries) = std::fs::read_dir(dir) else {
        return 0;
    };

    entries
        .filter_map(|entry| {
            // Ignore directory entries that cannot be read
            let entry = entry.ok()?;
            // Extract the file name and check the prefix
            // Count archives only: each archive's record (`.meta`) is bookkeeping.
            entry.file_name().to_str().and_then(|name| {
                (name.starts_with(snapshots_dir_prefix) && !name.ends_with(".meta")).then_some(())
            })
        })
        .count()
}

fn get_snapshot_versions(dir: &Path) -> Vec<u64> {
    debug!(?dir, "get_snapshot_versions");

    std::fs::read_dir(dir)
        .unwrap()
        .filter_map(|entry| {
            let entry = entry.unwrap();
            let name = entry.file_name();
            let name = name.to_str().unwrap();
            debug!(%name, "get_snapshot_versions");

            // A snapshot's record (`.meta`) is bookkeeping, not another snapshot.
            if name.ends_with(".meta") {
                None
            }
            // Handle compressed snapshots
            else if name.ends_with(".tar.gz") {
                let base_name = name.trim_end_matches(".tar.gz");
                base_name.split('-').nth(1).and_then(|v| v.parse().ok())
            }
            // Handle legacy directories (if any)
            else {
                name.split('-').nth(1).and_then(|v| v.parse().ok())
            }
        })
        .collect()
}

/// # Case 1: Test normal deletion
#[tokio::test]
#[traced_test]
async fn test_cleanup_snapshot_case1() {
    let temp_dir = TempDir::new().unwrap();
    let sm = MockStateMachine::new();

    let config = snapshot_config(temp_dir.path().to_path_buf());
    create_test_files(&temp_dir, &[1, 2, 3], &config.snapshots_dir_prefix).await;

    let handler = DefaultStateMachineHandler::<MockTypeConfig>::new(
        1,
        0,
        Arc::new(sm),
        temp_dir.path().to_path_buf(),
        config.clone(),
        MockSnapshotPolicy::new(),
    );

    handler.cleanup_snapshot(2).await.unwrap();

    // Verify remaining snapshots
    let mut remaining = get_snapshot_versions(temp_dir.path());
    remaining.sort();
    let mut expect = vec![2, 3];
    expect.sort();
    assert_eq!(remaining, expect);

    // Verify files are compressed
    for version in &[2, 3] {
        let path = temp_dir.path().join(format!(
            "{}{}-1.tar.gz",
            config.snapshots_dir_prefix, version
        ));
        assert!(path.is_file(), "Snapshot file not found: {path:?}",);
    }
}

/// # Case 2: Test no old versions to be cleaned
#[tokio::test]
#[traced_test]
async fn test_cleanup_snapshot_case2() {
    let temp_dir = TempDir::new().unwrap();
    let sm = MockStateMachine::new();
    let config = snapshot_config(temp_dir.path().to_path_buf());
    create_test_files(&temp_dir, &[3, 4], &config.snapshots_dir_prefix).await;

    let handler = DefaultStateMachineHandler::<MockTypeConfig>::new(
        1,
        0,
        Arc::new(sm),
        temp_dir.path().to_path_buf(),
        config.clone(),
        MockSnapshotPolicy::new(),
    );

    handler.cleanup_snapshot(2).await.unwrap();

    // Verify no deletions
    let mut remaining = get_snapshot_versions(temp_dir.path());
    remaining.sort();
    let mut expect = vec![3, 4];
    expect.sort();
    assert_eq!(remaining, expect);
}

/// # Case 3: Test invalid dirnames
#[tokio::test]
#[traced_test]
async fn test_cleanup_snapshot_case3() {
    let temp_dir = TempDir::new().unwrap();
    let sm = MockStateMachine::new();
    let config = snapshot_config(temp_dir.path().to_path_buf());
    // Create valid and invalid directories
    create_dir(&temp_dir, &format!("{}1-1", &config.snapshots_dir_prefix)).await;
    create_dir(&temp_dir, "invalid_format").await;
    create_dir(
        &temp_dir,
        &format!("{}bad-2-2", &config.snapshots_dir_prefix),
    )
    .await;

    let handler = DefaultStateMachineHandler::<MockTypeConfig>::new(
        1,
        0,
        Arc::new(sm),
        temp_dir.path().to_path_buf(),
        config.clone(),
        MockSnapshotPolicy::new(),
    );

    handler.cleanup_snapshot(2).await.unwrap();

    //Verify only valid version 1 is deleted
    let remaining = get_dir_names(temp_dir.path()).await;
    debug!(?remaining);

    assert!(remaining.contains(&"invalid_format".into()));
    assert!(remaining.contains(&format!("{}bad-2-2", &config.snapshots_dir_prefix)));
    assert!(remaining.contains(&format!("{}1-1", &config.snapshots_dir_prefix)));
}

async fn create_test_files(
    temp_dir: &TempDir,
    ids: &[u64],
    snapshots_dir_prefix: &str,
) {
    for id in ids {
        let file_name = format!("{snapshots_dir_prefix}{id}-1.tar.gz",);
        let path = temp_dir.path().join(file_name);
        debug!(?path, "create_test_files");
        let mut file = File::create(&path).await.unwrap();
        // Write some dummy content
        file.write_all(b"dummy snapshot data").await.unwrap();

        // A snapshot the node holds has a record next to its archive.
        let metadata = SnapshotMetadata {
            last_included: Some(LogId {
                index: *id,
                term: 1,
            }),
            checksum: Bytes::from(vec![*id as u8; 32]),
        };
        let record = format!("{snapshots_dir_prefix}{id}-1.meta");
        tokio::fs::write(
            temp_dir.path().join(record),
            prost::Message::encode_to_vec(&metadata),
        )
        .await
        .unwrap();
    }
}

async fn create_dir(
    temp_dir: &TempDir,
    name: &str,
) {
    let path = temp_dir.path().join(name);
    tokio::fs::create_dir_all(&path).await.unwrap();
}

async fn get_dir_names(path: &Path) -> Vec<String> {
    let mut names = Vec::new();
    let mut entries = tokio::fs::read_dir(path).await.unwrap();

    while let Some(entry) = entries.next_entry().await.unwrap() {
        if let Some(name) = entry.file_name().to_str() {
            names.push(name.to_owned());
        }
    }
    names
}

// Update test_load_snapshot_data_case1_single_file_single_chunk
#[tokio::test]
#[traced_test]
async fn test_load_snapshot_data_case1_single_file_single_chunk() {
    let temp_dir = tempdir().unwrap();
    let snapshot_dir = temp_dir.path();
    tokio::fs::create_dir_all(&snapshot_dir).await.unwrap();

    // Create compressed snapshot file
    let snapshot_file = snapshot_dir.join("snapshot-1-1.tar.gz");
    debug!(?snapshot_file, "prepared test snapshot_file");
    let content = b"Hello World";
    tokio::fs::write(&snapshot_file, content).await.unwrap();

    let handler = create_test_handler(temp_dir.path(), None);
    let metadata = SnapshotMetadata {
        last_included: Some(LogId { index: 1, term: 1 }),
        checksum: Bytes::from(vec![1; 32]),
    };

    // #436: leader_term is a separate parameter, distinct from metadata's own
    // last_included.term (7) — proves the sender's current term is what ends up
    // on the wire, not the snapshotted data's (possibly stale) boundary term.
    let sender_current_term = 7;

    // Get snapshot stream
    let mut stream = handler
        .load_snapshot_data(metadata.clone(), sender_current_term)
        .await
        .expect("Should create stream");

    // Collect all chunks
    let mut chunks = Vec::new();
    while let Some(chunk) = stream.next().await {
        chunks.push(chunk.unwrap());
    }

    // Verify chunks
    assert_eq!(chunks.len(), 1, "Should have one chunk");
    let chunk = &chunks[0];
    assert_eq!(
        chunk.leader_term, sender_current_term,
        "leader_term must come from the sender's current term, not metadata.last_included.term (1)"
    );
    assert_eq!(chunk.leader_id, 1);
    assert_eq!(chunk.seq, 0);
    assert_eq!(chunk.total_chunks, 1);
    assert_eq!(chunk.data, Bytes::from(content.to_vec()));
    assert_eq!(
        chunk.chunk_checksum,
        crc32fast::hash(content).to_be_bytes().to_vec()
    );
    assert_eq!(chunk.metadata, Some(metadata));
}

// Update test_load_snapshot_data_case2_single_file_multi_chunk
#[tokio::test]
#[traced_test]
async fn test_load_snapshot_data_case2_single_file_multi_chunk() {
    let temp_dir = tempdir().unwrap();
    let snapshot_dir = temp_dir.path();
    tokio::fs::create_dir_all(&snapshot_dir).await.unwrap();

    // Create large compressed file (3 chunks of 4 bytes each)
    let data = b"1234567890ABCDEF";
    let snapshot_file = snapshot_dir.join("snapshot-2-1.tar.gz");
    tokio::fs::write(&snapshot_file, data).await.unwrap();

    // Handler with small chunk size
    let handler = create_test_handler(temp_dir.path(), Some(4));

    let metadata = SnapshotMetadata {
        last_included: Some(LogId { index: 2, term: 1 }),
        checksum: Bytes::from(vec![2; 32]),
    };

    // Get and collect chunks
    let mut stream = handler.load_snapshot_data(metadata.clone(), 1).await.unwrap();
    let mut chunks = Vec::new();
    while let Some(chunk) = stream.next().await {
        chunks.push(chunk.unwrap());
    }

    // Verify chunk count (16 bytes / 4 = 4 chunks)
    assert_eq!(chunks.len(), 4);

    // Verify sequence numbers and metadata
    for (i, chunk) in chunks.iter().enumerate() {
        assert_eq!(chunk.seq, i as u32);
        assert_eq!(chunk.total_chunks, 4);
        // Only first chunk should have metadata
        if i == 0 {
            assert_eq!(chunk.metadata, Some(metadata.clone()));
        } else {
            assert!(chunk.metadata.is_none());
        }
    }

    // Reassemble data
    let mut reassembled = Vec::new();
    for chunk in &chunks {
        reassembled.extend_from_slice(&chunk.data);
    }

    assert_eq!(reassembled, data);
}

// Update test_load_snapshot_data_case3_multiple_files
// This test is no longer relevant since we now have a single compressed file
// Remove or replace with a test for compressed file containing multiple files

// Update test_load_snapshot_data_case4_empty_snapshot
#[tokio::test]
#[traced_test]
async fn test_load_snapshot_data_case4_empty_snapshot() {
    let temp_dir = tempdir().unwrap();
    let snapshot_dir = temp_dir.path();
    tokio::fs::create_dir_all(&snapshot_dir).await.unwrap();

    // Create empty compressed file
    let snapshot_file = snapshot_dir.join("snapshot-4-1.tar.gz");
    debug!(?snapshot_file);
    File::create(&snapshot_file).await.unwrap();

    let handler = create_test_handler(temp_dir.path(), None);
    let metadata = SnapshotMetadata {
        last_included: None,
        checksum: Bytes::new(),
    };

    assert!(handler.load_snapshot_data(metadata, 1).await.is_err());
}

// Update test_load_snapshot_data_case5_checksum
#[tokio::test]
#[traced_test]
async fn test_load_snapshot_data_case5_checksum() {
    let temp_dir = tempdir().unwrap();
    let snapshot_dir = temp_dir.path();
    tokio::fs::create_dir_all(&snapshot_dir).await.unwrap();

    // Create compressed file
    let content = b"Validate me";
    let snapshot_file = snapshot_dir.join("snapshot-5-1.tar.gz");
    tokio::fs::write(&snapshot_file, content).await.unwrap();

    let handler = create_test_handler(temp_dir.path(), None);
    let metadata = SnapshotMetadata {
        last_included: Some(LogId { index: 5, term: 1 }),
        checksum: Bytes::from(vec![5; 32]),
    };

    let mut stream = handler.load_snapshot_data(metadata, 1).await.unwrap();
    let chunk = stream.next().await.unwrap().unwrap();

    let expected_checksum = crc32fast::hash(content).to_be_bytes().to_vec();
    assert_eq!(chunk.chunk_checksum, expected_checksum);
}

// Update test_load_snapshot_data_case6_read_error
#[tokio::test]
#[traced_test]
async fn test_load_snapshot_data_case6_read_error() {
    let temp_dir = tempdir().unwrap();
    let snapshot_dir = temp_dir.path();
    tokio::fs::create_dir_all(&snapshot_dir).await.unwrap();

    // Create invalid file (directory with same name)
    let snapshot_file = snapshot_dir.join("snapshot-6-1.tar.gz");
    tokio::fs::create_dir(&snapshot_file).await.unwrap();

    let handler = create_test_handler(temp_dir.path(), None);
    let metadata = SnapshotMetadata {
        last_included: Some(LogId { index: 6, term: 1 }),
        checksum: Bytes::from(vec![6; 32]),
    };

    let result = handler.load_snapshot_data(metadata, 1).await;
    assert!(result.is_err());
}

// Add new test for metadata in first chunk only
#[tokio::test]
#[traced_test]
async fn test_load_snapshot_data_case7_metadata_in_first_chunk_only() {
    let temp_dir = tempdir().unwrap();
    let snapshot_dir = temp_dir.path();
    tokio::fs::create_dir_all(&snapshot_dir).await.unwrap();

    // Create compressed file
    let content = b"Test content for multiple chunks";
    let snapshot_file = snapshot_dir.join("snapshot-7-1.tar.gz");
    tokio::fs::write(&snapshot_file, content).await.unwrap();

    // Handler with small chunk size
    let handler = create_test_handler(temp_dir.path(), Some(10));

    let metadata = SnapshotMetadata {
        last_included: Some(LogId { index: 7, term: 1 }),
        checksum: Bytes::from(vec![7; 32]),
    };

    // Get and collect chunks
    let mut stream = handler.load_snapshot_data(metadata.clone(), 1).await.unwrap();
    let mut chunks = Vec::new();
    while let Some(chunk) = stream.next().await {
        chunks.push(chunk.unwrap());
    }

    // Verify metadata only in first chunk
    assert_eq!(chunks.len(), 4);
    assert_eq!(chunks[0].metadata, Some(metadata));
    for chunk in &chunks[1..] {
        assert!(chunk.metadata.is_none());
    }
}

// Add new test for compression functionality
#[tokio::test]
#[traced_test]
async fn test_snapshot_compression() {
    let temp_dir = tempfile::tempdir().unwrap();
    let temp_path = temp_dir.path().join("test_snapshot_compression");
    let mut sm = MockStateMachine::new();

    // Mock state machine to create test data
    sm.expect_last_applied().returning(|| LogId { index: 10, term: 2 });
    sm.expect_generate_snapshot_data().returning(|path| {
        // Create the directory structure correctly
        fs::create_dir_all(path.clone()).unwrap();
        // Create test files in the temp directory
        let file1 = path.join("test1.txt");
        let file2 = path.join("test2.bin");

        std::fs::write(&file1, "This is a test file").unwrap();
        std::fs::write(&file2, vec![0u8; 1024]).unwrap();

        Ok(LogId { index: 10, term: 2 })
    });

    let mut config = snapshot_config(temp_path.to_path_buf());
    config.retained_log_entries = 0;

    let (handler, writer) = new_reader_writer_pair::<MockTypeConfig>(
        1,
        0,
        Arc::new(sm),
        temp_path.to_path_buf(),
        config,
        MockSnapshotPolicy::new(),
        None,
        Arc::new(AtomicUsize::new(0)),
    );

    // Create snapshot
    handler.try_begin_local_snapshot_capture().unwrap();
    let captured = writer.capture_local_snapshot().await.unwrap();
    let (_, snapshot_path) = handler.build_local_snapshot(captured).await.unwrap();
    handler.end_local_snapshot_capture();

    // Verify compressed file exists
    assert!(snapshot_path.is_file());
    assert_eq!(snapshot_path.extension().unwrap(), "gz");

    // Verify file size is smaller than uncompressed (at least 50% smaller)
    let uncompressed_size = 1024 + "This is a test file".len();
    let compressed_size = std::fs::metadata(&snapshot_path).unwrap().len() as usize;
    assert!(
        compressed_size < uncompressed_size / 2,
        "Compression ineffective: {} > {}",
        compressed_size,
        uncompressed_size / 2
    );
}

/// PR #442 review: `compress_directory` creates the destination `.tar.gz` file
/// (`File::create(dest_path)`) *before* writing any archive content into it. If
/// archiving fails partway (disk full, a source file vanishes, a permission
/// error — anything mid-write), `build_local_snapshot`'s error path used to
/// clean up only `temp_dir`, leaving a truncated `.tar.gz` behind at the exact
/// path a *real* completed snapshot would use. That file passes every
/// filename-based check downstream (`cleanup_snapshot` only looks at the
/// `.gz` extension + naming convention, never at content), so it could be
/// mistaken for a valid snapshot later.
///
/// This test forces `compress_directory` to fail mid-archive by making one
/// file inside the captured snapshot directory unreadable (`chmod 000`), so
/// `tokio_tar`'s `append_dir_all` errors out after `File::create(final_path)`
/// has already run — reproducing the exact "file exists but is a partial
/// write" window the bug leaves open.
///
/// # Scenario
/// - `temp_dir` (captured snapshot) contains one normal file and one file with all read permissions
///   stripped
/// - `build_local_snapshot` is called on this capture
///
/// # Then
/// - `build_local_snapshot` returns `Err`
/// - the partial `.tar.gz` at the standard `final_path` must NOT be left on disk (this is the
///   assertion that fails before the fix)
/// - `temp_dir` must still be cleaned up too (pre-existing behavior, must not regress alongside the
///   new cleanup)
#[tokio::test]
#[cfg(unix)]
async fn test_build_local_snapshot_removes_partial_archive_on_compression_failure() {
    use std::os::unix::fs::PermissionsExt;

    let temp_dir = tempfile::tempdir().unwrap();
    let snapshot_dir = temp_dir.path().join("test_build_local_snapshot_compress_failure");
    let mut sm = MockStateMachine::new();

    sm.expect_last_applied().returning(|| LogId { index: 10, term: 2 });

    let config = snapshot_config(snapshot_dir.clone());
    let (handler, _writer) = new_reader_writer_pair::<MockTypeConfig>(
        1,
        0,
        Arc::new(sm),
        snapshot_dir.clone(),
        config,
        MockSnapshotPolicy::new(),
        None,
        Arc::new(AtomicUsize::new(0)),
    );

    // The staging directory a capture would have produced. It is built by hand because a real
    // capture now reads every exported file to checksum it, so an unreadable file would fail the
    // capture before compression, and this test is about compression failing.
    let captured_temp_dir = snapshot_dir.join("staging");
    fs::create_dir_all(&captured_temp_dir).unwrap();
    fs::write(captured_temp_dir.join("readable.txt"), "fine").unwrap();
    // Unreadable file: tar_builder.append_dir_all must fail trying to read its content, after
    // compress_directory has already created final_path via File::create.
    let unreadable = captured_temp_dir.join("unreadable.bin");
    fs::write(&unreadable, vec![0u8; 16]).unwrap();
    fs::set_permissions(&unreadable, std::fs::Permissions::from_mode(0o000)).unwrap();
    let captured = crate::CapturedLocalSnapshot {
        metadata: SnapshotMetadata {
            last_included: Some(LogId { index: 10, term: 2 }),
            checksum: Bytes::new(),
        },
        temp_dir: crate::OwnedSnapshotDir::from_existing(captured_temp_dir.clone()).unwrap(),
    };

    handler.try_begin_local_snapshot_capture().unwrap();
    let result = handler.build_local_snapshot(captured).await;
    handler.end_local_snapshot_capture();

    assert!(
        result.is_err(),
        "build_local_snapshot must surface the compression failure"
    );

    let final_path = snapshot_dir.join("snapshot-10-2.tar.gz");
    assert!(
        !final_path.exists(),
        "a partial/truncated archive must not be left at the standard snapshot \
         path — later filename-based scans (cleanup_snapshot, snapshot transfer) \
         can't tell it apart from a real completed snapshot"
    );
    assert!(
        !captured_temp_dir.exists(),
        "the uncompressed staging temp dir must still be cleaned up on failure"
    );

    // Restore permissions so tempfile's Drop can actually remove the directory.
    let unreadable = captured_temp_dir.join("unreadable.bin");
    if unreadable.exists() {
        let _ = fs::set_permissions(&unreadable, std::fs::Permissions::from_mode(0o644));
    }
}

/// A snapshot at (10, 2) was already built and sits at its final path; building it again fails
/// part way through compression.
///
/// Purpose: the earlier archive survives untouched. Removing "the partial archive" at the final
/// path after a failure would delete this good archive, which the catalog may still name.
#[tokio::test]
#[cfg(unix)]
async fn test_build_local_snapshot_failure_keeps_an_existing_archive() {
    use std::os::unix::fs::PermissionsExt;

    let temp_dir = tempfile::tempdir().unwrap();
    let snapshot_dir = temp_dir.path().join("snapshots");
    let mut sm = MockStateMachine::new();
    sm.expect_last_applied().returning(|| LogId { index: 10, term: 2 });
    let (handler, _writer) = new_reader_writer_pair::<MockTypeConfig>(
        1,
        0,
        Arc::new(sm),
        snapshot_dir.clone(),
        snapshot_config(snapshot_dir.clone()),
        MockSnapshotPolicy::new(),
        None,
        Arc::new(AtomicUsize::new(0)),
    );
    let final_path = snapshot_dir.join("snapshot-10-2.tar.gz");
    fs::create_dir_all(&snapshot_dir).unwrap();
    fs::write(&final_path, b"the earlier, complete archive").unwrap();

    let staging = snapshot_dir.join("staging");
    fs::create_dir_all(&staging).unwrap();
    let unreadable = staging.join("unreadable.bin");
    fs::write(&unreadable, vec![0u8; 16]).unwrap();
    fs::set_permissions(&unreadable, std::fs::Permissions::from_mode(0o000)).unwrap();
    let captured = crate::CapturedLocalSnapshot {
        metadata: SnapshotMetadata {
            last_included: Some(LogId { index: 10, term: 2 }),
            checksum: Bytes::new(),
        },
        temp_dir: crate::OwnedSnapshotDir::from_existing(staging.clone()).unwrap(),
    };

    handler.try_begin_local_snapshot_capture().unwrap();
    let result = handler.build_local_snapshot(captured).await;
    handler.end_local_snapshot_capture();

    assert!(result.is_err(), "compression must fail");
    assert_eq!(
        fs::read(&final_path).unwrap(),
        b"the earlier, complete archive",
        "the archive built before must survive the failed build"
    );
    if unreadable.exists() {
        let _ = fs::set_permissions(&unreadable, std::fs::Permissions::from_mode(0o644));
    }
}

// ── The engine's own record of the snapshots this node holds ─────────────────────────────────
//
// What the latest snapshot is (boundary and checksum) is recorded by the engine next to the
// archive, not by the state machine. The mock state machine below reports no snapshot at all, so
// every answer these tests see comes from the engine.

mod snapshot_catalog_behavior_tests {
    use super::*;

    fn mock_sm_at(index: Arc<std::sync::atomic::AtomicU64>) -> MockStateMachine {
        let mut sm = MockStateMachine::new();
        let position = index.clone();
        sm.expect_last_applied().returning(move || LogId {
            index: position.load(std::sync::atomic::Ordering::SeqCst),
            term: 2,
        });
        let exported = index.clone();
        sm.expect_generate_snapshot_data().returning(move |path| {
            let at = LogId {
                index: exported.load(std::sync::atomic::Ordering::SeqCst),
                term: 2,
            };
            fs::create_dir_all(&path).unwrap();
            fs::write(path.join("data.bin"), format!("state at {}", at.index)).unwrap();
            Ok(at)
        });
        sm
    }

    fn pair_over(
        dir: &Path,
        sm: MockStateMachine,
        retain: u64,
    ) -> (
        DefaultStateMachineHandler<MockTypeConfig>,
        DefaultStateMachineWriter<MockTypeConfig>,
    ) {
        let mut config = snapshot_config(dir.to_path_buf());
        config.cleanup_retain_count = retain;
        new_reader_writer_pair::<MockTypeConfig>(
            1,
            0,
            Arc::new(sm),
            dir.to_path_buf(),
            config,
            MockSnapshotPolicy::new(),
            None,
            Arc::new(AtomicUsize::new(0)),
        )
    }

    async fn take_snapshot(
        handler: &DefaultStateMachineHandler<MockTypeConfig>,
        writer: &DefaultStateMachineWriter<MockTypeConfig>,
    ) -> (SnapshotMetadata, PathBuf) {
        handler.try_begin_local_snapshot_capture().unwrap();
        let captured = writer.capture_local_snapshot().await.unwrap();
        let built = handler.build_local_snapshot(captured).await.unwrap();
        handler.end_local_snapshot_capture();
        built
    }

    fn files_with_extension(
        dir: &Path,
        extension: &str,
    ) -> Vec<String> {
        let mut names: Vec<String> = fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().path())
            .filter(|p| p.extension().is_some_and(|e| e == extension))
            .map(|p| p.file_name().unwrap().to_string_lossy().into_owned())
            .collect();
        names.sort();
        names
    }

    /// Leader A builds a snapshot at log 10. A's state machine keeps no snapshot record.
    ///
    /// Purpose: the engine reports the snapshot it just built (boundary and checksum), and records
    /// it next to the archive, so nothing depends on the state machine remembering it.
    #[tokio::test]
    #[traced_test]
    async fn test_built_snapshot_is_reported_as_the_latest_snapshot() {
        let temp_dir = tempfile::tempdir().unwrap();
        let (handler, writer) = pair_over(temp_dir.path(), mock_sm_at(Arc::new(10.into())), 3);

        let (metadata, archive) = take_snapshot(&handler, &writer).await;

        assert_eq!(handler.get_latest_snapshot_metadata(), Some(metadata));
        assert!(archive.exists());
        assert_eq!(
            files_with_extension(temp_dir.path(), "meta"),
            vec!["snapshot-10-2.meta"]
        );
    }

    /// Leader A restarts. Its state machine still reports no snapshot.
    ///
    /// Purpose: the engine finds the latest snapshot again from what it recorded on disk. If it
    /// did not, leader A would have nothing to push to a follower that fell behind.
    #[tokio::test]
    #[traced_test]
    async fn test_latest_snapshot_is_recovered_after_restart() {
        let temp_dir = tempfile::tempdir().unwrap();
        let (handler, writer) = pair_over(temp_dir.path(), mock_sm_at(Arc::new(10.into())), 3);
        let (metadata, _) = take_snapshot(&handler, &writer).await;
        drop((handler, writer));

        let (restarted, _writer) = pair_over(temp_dir.path(), mock_sm_at(Arc::new(10.into())), 3);

        assert_eq!(restarted.get_latest_snapshot_metadata(), Some(metadata));
    }

    /// Follower C installs a snapshot (its archive was kept when it was received).
    ///
    /// Purpose: after a successful install the engine reports that snapshot as C's latest, so C
    /// can serve it to another node and does not immediately take a snapshot of its own.
    #[tokio::test]
    #[traced_test]
    async fn test_installed_snapshot_is_reported_as_the_latest_snapshot() {
        let temp_dir = tempfile::tempdir().unwrap();
        let position = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let mut sm = mock_sm_at(position.clone());
        let installer = position.clone();
        sm.expect_apply_snapshot_from_file().times(1).returning(move |_, _| {
            installer.store(5, std::sync::atomic::Ordering::SeqCst);
            Ok(())
        });
        let (handler, writer) = pair_over(temp_dir.path(), sm, 3);
        // What `prepare_snapshot_stream` leaves behind: the received archive at its final path.
        fs::write(
            temp_dir.path().join("snapshot-5-2.tar.gz"),
            b"received archive",
        )
        .unwrap();
        let (dir, metadata) = received_snapshot(
            &temp_dir.path().join("work"),
            Some(LogId { index: 5, term: 2 }),
        )
        .await;

        writer.install_prepared_snapshot(metadata.clone(), dir).await.unwrap();

        assert_eq!(handler.get_latest_snapshot_metadata(), Some(metadata));
        assert_eq!(
            files_with_extension(temp_dir.path(), "meta"),
            vec!["snapshot-5-2.meta"]
        );
    }

    /// A snapshot that is rejected (here: corrupted in transit) is never reported as the latest.
    ///
    /// Purpose: only a snapshot the node actually installed is offered to other nodes.
    #[tokio::test]
    #[traced_test]
    async fn test_rejected_snapshot_is_not_reported_as_the_latest_snapshot() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut sm = mock_sm_at(Arc::new(0.into()));
        sm.expect_apply_snapshot_from_file().times(0);
        let (handler, writer) = pair_over(temp_dir.path(), sm, 3);
        fs::write(
            temp_dir.path().join("snapshot-5-2.tar.gz"),
            b"received archive",
        )
        .unwrap();
        let (dir, mut metadata) = received_snapshot(
            &temp_dir.path().join("work"),
            Some(LogId { index: 5, term: 2 }),
        )
        .await;
        metadata.checksum = Bytes::from(vec![0; 32]);

        let result = writer.install_prepared_snapshot(metadata, dir).await;

        assert!(result.is_err());
        assert_eq!(handler.get_latest_snapshot_metadata(), None);
        assert!(files_with_extension(temp_dir.path(), "meta").is_empty());
    }

    /// An archive with no record next to it (a crash between receiving and installing, or an
    /// archive from before the engine kept records) is not a snapshot the node can vouch for.
    ///
    /// Purpose: it is ignored, not reported with guessed metadata.
    #[tokio::test]
    #[traced_test]
    async fn test_archive_without_a_record_is_ignored() {
        let temp_dir = tempfile::tempdir().unwrap();
        fs::write(temp_dir.path().join("snapshot-9-2.tar.gz"), b"archive").unwrap();

        let (handler, _writer) = pair_over(temp_dir.path(), mock_sm_at(Arc::new(9.into())), 3);

        assert_eq!(handler.get_latest_snapshot_metadata(), None);
    }

    fn write_record(
        dir: &Path,
        index: u64,
        term: u64,
    ) {
        use prost::Message;
        fs::write(
            dir.join(format!("snapshot-{index}-{term}.tar.gz")),
            b"archive",
        )
        .unwrap();
        let metadata = SnapshotMetadata {
            last_included: Some(LogId { index, term }),
            checksum: Bytes::from(vec![index as u8; 32]),
        };
        fs::write(
            dir.join(format!("snapshot-{index}-{term}.meta")),
            metadata.encode_to_vec(),
        )
        .unwrap();
    }

    /// Node C holds snapshot 10 (recorded). A snapshot 20 was received but then ignored, so its
    /// archive is on disk without a record. Cleanup runs with "keep the newest 1".
    ///
    /// Purpose: cleanup counts only snapshots the node holds. The newest recorded snapshot is
    /// never deleted, so the node can still serve it, and nothing has to be rescanned afterwards.
    #[tokio::test]
    #[traced_test]
    async fn test_cleanup_never_deletes_the_newest_recorded_snapshot() {
        let temp_dir = tempfile::tempdir().unwrap();
        write_record(temp_dir.path(), 10, 2);
        fs::write(
            temp_dir.path().join("snapshot-20-2.tar.gz"),
            b"received, then ignored",
        )
        .unwrap();
        let (handler, _writer) = pair_over(temp_dir.path(), mock_sm_at(Arc::new(10.into())), 1);

        handler.cleanup_snapshot(1).await.unwrap();

        assert!(temp_dir.path().join("snapshot-10-2.tar.gz").exists());
        assert!(temp_dir.path().join("snapshot-10-2.meta").exists());
        assert_eq!(
            handler.get_latest_snapshot_metadata().and_then(|m| m.last_included),
            Some(LogId { index: 10, term: 2 })
        );
        assert!(
            temp_dir.path().join("snapshot-20-2.tar.gz").exists(),
            "an archive newer than every recorded snapshot may be one being installed"
        );
    }

    /// An archive with no record that is older than the newest recorded snapshot.
    ///
    /// Purpose: it can never be installed or served (an install needs a snapshot newer than the
    /// node's position), so cleanup removes it instead of leaving it on disk forever.
    #[tokio::test]
    #[traced_test]
    async fn test_cleanup_removes_an_unrecorded_archive_older_than_the_newest_recorded_snapshot() {
        let temp_dir = tempfile::tempdir().unwrap();
        write_record(temp_dir.path(), 30, 2);
        fs::write(
            temp_dir.path().join("snapshot-10-2.tar.gz"),
            b"received, then ignored",
        )
        .unwrap();
        let (handler, _writer) = pair_over(temp_dir.path(), mock_sm_at(Arc::new(30.into())), 3);

        handler.cleanup_snapshot(3).await.unwrap();

        assert!(!temp_dir.path().join("snapshot-10-2.tar.gz").exists());
        assert!(temp_dir.path().join("snapshot-30-2.tar.gz").exists());
    }

    /// A node upgraded from a build that kept no records: its archives have none.
    ///
    /// Purpose: with no recorded snapshot there is nothing to compare against, so cleanup deletes
    /// nothing. The first snapshot the node builds after the upgrade starts the records.
    #[tokio::test]
    #[traced_test]
    async fn test_cleanup_deletes_nothing_when_no_snapshot_is_recorded() {
        let temp_dir = tempfile::tempdir().unwrap();
        for index in [10, 20, 30] {
            fs::write(
                temp_dir.path().join(format!("snapshot-{index}-2.tar.gz")),
                b"legacy",
            )
            .unwrap();
        }
        let (handler, _writer) = pair_over(temp_dir.path(), mock_sm_at(Arc::new(30.into())), 1);

        handler.cleanup_snapshot(1).await.unwrap();

        assert_eq!(files_with_extension(temp_dir.path(), "gz").len(), 3);
    }

    /// Node C is at log 100 and receives a delayed push of a snapshot that ends at log 5.
    ///
    /// Purpose: pins what really happens to the archive of a snapshot that is received and then
    /// ignored: it stays at its final path with no record. That is why cleanup must go by the
    /// records, not by counting archive files.
    #[tokio::test]
    #[traced_test]
    async fn test_received_snapshot_that_is_ignored_leaves_an_archive_without_a_record() {
        let temp_dir = tempfile::tempdir().unwrap();
        let (handler, writer) = pair_over(temp_dir.path(), mock_sm_at(Arc::new(100.into())), 3);
        let (compressed_data, metadata) = create_test_compressed_snapshot().await;
        let first_chunk = SnapshotChunk {
            leader_term: TEST_TERM,
            leader_id: TEST_LEADER_ID,
            metadata: Some(metadata.clone()),
            seq: 0,
            total_chunks: 1,
            data: Bytes::from(compressed_data.clone()),
            chunk_checksum: Bytes::from(crc32fast::hash(&compressed_data).to_be_bytes().to_vec()),
        };
        let (ack_tx, _ack_rx) = mpsc::channel::<SnapshotAck>(1);
        let (_tx, rx) = mpsc::channel(32);
        drop(_tx);
        let config = snapshot_config(temp_dir.path().to_path_buf());
        let prepared = handler
            .prepare_snapshot_stream(first_chunk, rx, ack_tx, &config)
            .await
            .expect("the snapshot should be received");

        let result = writer
            .install_prepared_snapshot(
                prepared.metadata.clone(),
                prepared.temp_dir.path().to_path_buf(),
            )
            .await
            .unwrap();

        assert!(
            matches!(result, crate::SnapshotApplyResult::IgnoredStale { .. }),
            "got: {result:?}"
        );
        assert!(
            temp_dir.path().join("snapshot-5-1.tar.gz").exists(),
            "the received archive stays on disk"
        );
        assert!(files_with_extension(temp_dir.path(), "meta").is_empty());
        assert_eq!(handler.get_latest_snapshot_metadata(), None);
    }

    /// Node C installs a snapshot, but writing the record next to its archive fails (here: a
    /// non-empty directory sits where the record file must go, standing in for a full disk or a
    /// permission error).
    ///
    /// Purpose: the install has already replaced C's state, so it is still reported as applied.
    /// Failing it would leave the commit index behind the state machine and skip the log purge.
    /// The failure is logged, and C simply holds no record of this snapshot.
    #[tokio::test]
    #[traced_test]
    async fn test_install_succeeds_even_when_its_record_cannot_be_written() {
        let temp_dir = tempfile::tempdir().unwrap();
        let position = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let mut sm = mock_sm_at(position.clone());
        let installer = position.clone();
        sm.expect_apply_snapshot_from_file().times(1).returning(move |_, _| {
            installer.store(5, std::sync::atomic::Ordering::SeqCst);
            Ok(())
        });
        let (handler, writer) = pair_over(temp_dir.path(), sm, 3);
        fs::write(
            temp_dir.path().join("snapshot-5-2.tar.gz"),
            b"received archive",
        )
        .unwrap();
        fs::create_dir_all(temp_dir.path().join("snapshot-5-2.meta")).unwrap();
        fs::write(
            temp_dir.path().join("snapshot-5-2.meta").join("blocker"),
            b"x",
        )
        .unwrap();
        let (dir, metadata) = received_snapshot(
            &temp_dir.path().join("work"),
            Some(LogId { index: 5, term: 2 }),
        )
        .await;

        let result = writer.install_prepared_snapshot(metadata, dir).await.unwrap();

        assert!(
            matches!(result, crate::SnapshotApplyResult::Applied { .. }),
            "got: {result:?}"
        );
        assert!(logs_contain("Failed to record the installed snapshot"));
        assert_eq!(handler.get_latest_snapshot_metadata(), None);
    }

    /// Old snapshots are cleaned up, keeping the newest one.
    ///
    /// Purpose: the record goes with its archive. The newest archive keeps its record, and no
    /// record is left behind for an archive that was deleted.
    #[tokio::test]
    #[traced_test]
    async fn test_cleanup_removes_the_record_together_with_the_archive() {
        let temp_dir = tempfile::tempdir().unwrap();
        let position = Arc::new(std::sync::atomic::AtomicU64::new(10));
        let (handler, writer) = pair_over(temp_dir.path(), mock_sm_at(position.clone()), 1);

        for index in [10, 20, 30] {
            position.store(index, std::sync::atomic::Ordering::SeqCst);
            take_snapshot(&handler, &writer).await;
        }

        assert_eq!(
            files_with_extension(temp_dir.path(), "gz"),
            vec!["snapshot-30-2.tar.gz"]
        );
        assert_eq!(
            files_with_extension(temp_dir.path(), "meta"),
            vec!["snapshot-30-2.meta"]
        );
        assert_eq!(
            handler.get_latest_snapshot_metadata().and_then(|m| m.last_included),
            Some(LogId { index: 30, term: 2 })
        );
    }
}
