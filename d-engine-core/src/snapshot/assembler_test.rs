use std::sync::Arc;

use bytes::Bytes;
use d_engine_proto::common::LogId;
use d_engine_proto::server::storage::SnapshotMetadata;
use tempfile::tempdir;
use tokio::fs::read;
use tracing_test::traced_test;

use crate::SnapshotAssembler;
use crate::SnapshotPathManager;

#[tokio::test]
#[traced_test]
async fn sequential_chunks_assembly() {
    let dir = tempdir().unwrap();
    let path_mgr = Arc::new(SnapshotPathManager::new(
        dir.path().to_path_buf(),
        "snapshot-".to_string(),
    ));
    let mut assembler = SnapshotAssembler::new(path_mgr.clone()).await.unwrap();

    // Write 5 sequential chunks
    for i in 0..5 {
        let data = vec![i as u8; 1024];
        assembler.write_chunk(i, Bytes::from(data.clone())).await.unwrap();
    }

    let snapshot_meta = SnapshotMetadata {
        last_included: Some(LogId { index: 1, term: 1 }),
        checksum: Bytes::new(),
    };
    let final_path = assembler.finalize(&snapshot_meta).await.unwrap();
    let content = read(&final_path).await.unwrap();

    assert_eq!(content.len(), 5 * 1024);
    for (i, chunk) in content.chunks(1024).enumerate() {
        assert_eq!(chunk, vec![i as u8; 1024].as_slice());
    }
}

#[tokio::test]
#[traced_test]
async fn reject_out_of_order_chunks() {
    let dir = tempdir().unwrap();
    let path_mgr = Arc::new(SnapshotPathManager::new(
        dir.path().to_path_buf(),
        "snapshot-".to_string(),
    ));
    let mut assembler = SnapshotAssembler::new(path_mgr.clone()).await.unwrap();

    assembler.write_chunk(0, Bytes::from(vec![1])).await.unwrap();
    let result = assembler.write_chunk(2, Bytes::from(vec![3])).await;

    assert!(result.is_err());
}

#[tokio::test]
#[traced_test]
async fn detect_duplicate_chunk_index() {
    let dir = tempdir().unwrap();
    let path_mgr = Arc::new(SnapshotPathManager::new(
        dir.path().to_path_buf(),
        "snapshot-".to_string(),
    ));
    let mut assembler = SnapshotAssembler::new(path_mgr.clone()).await.unwrap();

    assembler.write_chunk(0, Bytes::from(vec![1])).await.unwrap();
    let result = assembler.write_chunk(0, Bytes::from(vec![1])).await;

    assert!(result.is_err());
}

#[tokio::test]
#[traced_test]
async fn handle_empty_chunk() {
    let dir = tempdir().unwrap();
    let path_mgr = Arc::new(SnapshotPathManager::new(
        dir.path().to_path_buf(),
        "snapshot-".to_string(),
    ));
    let mut assembler = SnapshotAssembler::new(path_mgr.clone()).await.unwrap();

    assembler.write_chunk(0, Bytes::new()).await.unwrap();
    assembler.write_chunk(1, Bytes::from(vec![1])).await.unwrap();

    let snapshot_meta = SnapshotMetadata {
        last_included: Some(LogId { index: 1, term: 1 }),
        checksum: Bytes::new(),
    };
    let final_path = assembler.finalize(&snapshot_meta).await.unwrap();
    let content = read(final_path).await.unwrap();
    assert_eq!(content, vec![1]);
}

#[tokio::test]
#[traced_test]
async fn return_correct_final_path() {
    let dir = tempdir().unwrap();
    let path_mgr = Arc::new(SnapshotPathManager::new(
        dir.path().to_path_buf(),
        "snapshot-".to_string(),
    ));
    let mut assembler = SnapshotAssembler::new(path_mgr.clone()).await.unwrap();

    let snapshot_meta = SnapshotMetadata {
        last_included: Some(LogId { index: 1, term: 1 }),
        checksum: Bytes::new(),
    };
    let final_path = assembler.finalize(&snapshot_meta).await.unwrap();
    assert!(final_path.ends_with("snapshot-1-1.tar.gz"));
    assert!(final_path.exists());
}

#[tokio::test]
#[traced_test]
async fn handle_large_data_volume() {
    let dir = tempdir().unwrap();
    let path_mgr = Arc::new(SnapshotPathManager::new(
        dir.path().to_path_buf(),
        "snapshot-".to_string(),
    ));
    let mut assembler = SnapshotAssembler::new(path_mgr.clone()).await.unwrap();

    // Write 1000 chunks of 4KB each (4MB total)
    for i in 0..1000 {
        assembler.write_chunk(i, Bytes::from(vec![i as u8; 4096])).await.unwrap();
    }

    let snapshot_meta = SnapshotMetadata {
        last_included: Some(LogId { index: 1, term: 1 }),
        checksum: Bytes::new(),
    };
    let final_path = assembler.finalize(&snapshot_meta).await.unwrap();
    let metadata = tokio::fs::metadata(final_path).await.unwrap();
    assert_eq!(metadata.len(), 1000 * 4096);
}

/// A first transfer writes some chunks and is abandoned; the leader retries with a new assembler.
///
/// Purpose: the retried snapshot holds only the data of the retry, never the abandoned chunks
/// appended in front of it.
#[tokio::test]
#[traced_test]
async fn test_assembler_on_stale_temp_file_does_not_append_old_data() {
    let dir = tempdir().unwrap();
    let path_mgr = Arc::new(SnapshotPathManager::new(
        dir.path().to_path_buf(),
        "snapshot-".to_string(),
    ));

    {
        let mut assembler = SnapshotAssembler::new(path_mgr.clone()).await.unwrap();
        for i in 0..3u32 {
            assembler.write_chunk(i, Bytes::from(vec![0xAAu8; 1024])).await.unwrap();
        }
        // Dropped without finalize.
    }

    let mut assembler = SnapshotAssembler::new(path_mgr.clone()).await.unwrap();
    for i in 0..3u32 {
        assembler.write_chunk(i, Bytes::from(vec![(i + 1) as u8; 1024])).await.unwrap();
    }
    let snapshot_meta = SnapshotMetadata {
        last_included: Some(LogId { index: 1, term: 1 }),
        checksum: Bytes::new(),
    };
    let final_path = assembler.finalize(&snapshot_meta).await.unwrap();
    let content = tokio::fs::read(&final_path).await.unwrap();

    let expected: Vec<u8> = (1..=3u8).flat_map(|b| vec![b; 1024]).collect();
    assert_eq!(content, expected, "only the retry's chunks, in order");
}

fn metadata(
    index: u64,
    term: u64,
) -> SnapshotMetadata {
    SnapshotMetadata {
        last_included: Some(LogId { index, term }),
        checksum: Bytes::new(),
    }
}

/// The names of the files in `dir`, sorted.
fn file_names(dir: &std::path::Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    names
}

/// A snapshot at (1, 1) received earlier sits at its final path; the same snapshot is received
/// again.
///
/// Purpose: the final path holds the complete new content, and the only file left is the
/// snapshot itself.
#[tokio::test]
async fn test_finalize_replaces_an_existing_snapshot_and_leaves_only_it() {
    let dir = tempdir().unwrap();
    let path_mgr = Arc::new(SnapshotPathManager::new(
        dir.path().to_path_buf(),
        "snapshot-".to_string(),
    ));
    std::fs::write(dir.path().join("snapshot-1-1.tar.gz"), b"received earlier").unwrap();

    let mut assembler = SnapshotAssembler::new(path_mgr).await.unwrap();
    assembler.write_chunk(0, Bytes::from_static(b"received now")).await.unwrap();
    let final_path = assembler.finalize(&metadata(1, 1)).await.unwrap();

    assert_eq!(read(&final_path).await.unwrap(), b"received now");
    assert_eq!(file_names(dir.path()), ["snapshot-1-1.tar.gz"]);
}

/// A transfer stops after some chunks: the leader died or the stream timed out, so the assembler
/// is dropped without being finalized.
///
/// Purpose: a snapshot already at the final path is untouched, and no temporary file is left.
#[tokio::test]
async fn test_unfinished_receive_leaves_the_existing_snapshot_and_no_temporary_file() {
    let dir = tempdir().unwrap();
    let path_mgr = Arc::new(SnapshotPathManager::new(
        dir.path().to_path_buf(),
        "snapshot-".to_string(),
    ));
    std::fs::write(dir.path().join("snapshot-1-1.tar.gz"), b"received earlier").unwrap();

    let mut assembler = SnapshotAssembler::new(path_mgr).await.unwrap();
    assembler
        .write_chunk(0, Bytes::from_static(b"half of a new snapshot"))
        .await
        .unwrap();
    drop(assembler);

    assert_eq!(
        std::fs::read(dir.path().join("snapshot-1-1.tar.gz")).unwrap(),
        b"received earlier"
    );
    assert_eq!(
        file_names(dir.path()),
        ["snapshot-1-1.tar.gz"],
        "no temporary file left"
    );
}
