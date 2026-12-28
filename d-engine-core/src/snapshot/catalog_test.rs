use std::fs;
use std::path::Path;
use std::sync::Arc;

use bytes::Bytes;
use d_engine_proto::common::LogId;
use d_engine_proto::server::storage::SnapshotMetadata;
use prost::Message;
use tempfile::tempdir;
use tracing_test::traced_test;

use super::SnapshotCatalog;
use crate::SnapshotPathManager;

fn metadata(
    index: u64,
    term: u64,
) -> SnapshotMetadata {
    SnapshotMetadata {
        last_included: Some(LogId { index, term }),
        checksum: Bytes::from(vec![index as u8; 32]),
    }
}

fn path_mgr_over(dir: &Path) -> SnapshotPathManager {
    SnapshotPathManager::new(dir.to_path_buf(), "snapshot-".to_string())
}

fn catalog_over(dir: &Path) -> SnapshotCatalog {
    SnapshotCatalog::open(Arc::new(path_mgr_over(dir)))
}

/// An archive and the record the engine wrote for it, as a finished snapshot leaves them.
fn write_snapshot(
    dir: &Path,
    index: u64,
    term: u64,
) {
    fs::write(
        dir.join(format!("snapshot-{index}-{term}.tar.gz")),
        b"archive",
    )
    .unwrap();
    fs::write(
        dir.join(format!("snapshot-{index}-{term}.meta")),
        metadata(index, term).encode_to_vec(),
    )
    .unwrap();
}

/// Purpose: with several snapshots on disk, the newest one is the node's latest.
#[test]
#[traced_test]
fn test_open_picks_the_newest_snapshot() {
    let dir = tempdir().unwrap();
    write_snapshot(dir.path(), 10, 1);
    write_snapshot(dir.path(), 30, 2);
    write_snapshot(dir.path(), 20, 2);

    assert_eq!(catalog_over(dir.path()).latest(), Some(metadata(30, 2)));
}

/// A record whose archive was deleted (cleanup crashed halfway) describes a snapshot the node no
/// longer has.
///
/// Purpose: it is ignored, and the newest snapshot that still has its archive is used.
#[test]
#[traced_test]
fn test_open_ignores_a_record_whose_archive_is_gone() {
    let dir = tempdir().unwrap();
    write_snapshot(dir.path(), 10, 1);
    write_snapshot(dir.path(), 20, 1);
    fs::remove_file(dir.path().join("snapshot-20-1.tar.gz")).unwrap();

    assert_eq!(catalog_over(dir.path()).latest(), Some(metadata(10, 1)));
}

/// A record that cannot be decoded (a damaged disk) must not stop the node from starting.
///
/// Purpose: it is ignored and reported, and the other snapshots are still found.
#[test]
#[traced_test]
fn test_open_ignores_an_undecodable_record() {
    let dir = tempdir().unwrap();
    write_snapshot(dir.path(), 10, 1);
    fs::write(dir.path().join("snapshot-20-1.tar.gz"), b"archive").unwrap();
    fs::write(dir.path().join("snapshot-20-1.meta"), b"not a record").unwrap();

    assert_eq!(catalog_over(dir.path()).latest(), Some(metadata(10, 1)));
    assert!(logs_contain("ignoring undecodable snapshot record"));
}

/// A record whose file name says one boundary while its content says another.
///
/// Purpose: it is not trusted: the archive is looked up by the boundary in the name.
#[test]
#[traced_test]
fn test_open_ignores_a_record_whose_name_disagrees_with_its_boundary() {
    let dir = tempdir().unwrap();
    fs::write(dir.path().join("snapshot-20-1.tar.gz"), b"archive").unwrap();
    fs::write(
        dir.path().join("snapshot-5-1.meta"),
        metadata(20, 1).encode_to_vec(),
    )
    .unwrap();

    assert_eq!(catalog_over(dir.path()).latest(), None);
}

/// Purpose: a directory that does not exist yet holds no snapshots, and is not an error.
#[test]
#[traced_test]
fn test_open_without_a_snapshots_directory_has_no_snapshot() {
    let dir = tempdir().unwrap();

    assert_eq!(catalog_over(&dir.path().join("missing")).latest(), None);
}

/// A late, older snapshot (for example one received after a newer one was built) is recorded but
/// must not replace the newer one as the latest.
///
/// Purpose: the latest snapshot never moves backwards.
#[tokio::test]
#[traced_test]
async fn test_publish_does_not_replace_a_newer_snapshot_with_an_older_one() {
    let dir = tempdir().unwrap();
    let catalog = catalog_over(dir.path());
    fs::write(dir.path().join("snapshot-30-2.tar.gz"), b"archive").unwrap();
    fs::write(dir.path().join("snapshot-10-1.tar.gz"), b"archive").unwrap();

    catalog.publish(&metadata(30, 2)).await.unwrap();
    catalog.publish(&metadata(10, 1)).await.unwrap();

    assert_eq!(catalog.latest(), Some(metadata(30, 2)));
    assert!(
        dir.path().join("snapshot-10-1.meta").exists(),
        "the older snapshot is still recorded"
    );
}

/// Purpose: a record written by `publish` is found again by a node that starts later.
#[tokio::test]
#[traced_test]
async fn test_published_record_survives_a_restart() {
    let dir = tempdir().unwrap();
    fs::write(dir.path().join("snapshot-10-1.tar.gz"), b"archive").unwrap();
    catalog_over(dir.path()).publish(&metadata(10, 1)).await.unwrap();

    assert_eq!(catalog_over(dir.path()).latest(), Some(metadata(10, 1)));
}

/// What a power loss can leave next to a finished snapshot at (10, 1): an archive that was never
/// recorded, a record still under its temporary name, the file and the directory of a snapshot
/// that was being received, and a record whose archive was already deleted by a prune.
///
/// Purpose: at startup everything except the recorded snapshot is removed, and each removal is
/// logged with the file's name. Calls the blocking half directly, so its log lines are emitted on
/// the test's thread where the test can read them.
#[test]
#[traced_test]
fn test_remove_leftovers_keeps_the_recorded_snapshot_and_removes_the_rest() {
    let dir = tempdir().unwrap();
    write_snapshot(dir.path(), 10, 1);
    let leftover_files = [
        "snapshot-20-1.tar.gz",
        ".d-engine-tmp-AbC123",
        ".d-engine-tmp-XyZ789",
    ];
    for name in leftover_files {
        fs::write(dir.path().join(name), b"left by a power loss").unwrap();
    }
    fs::create_dir_all(dir.path().join(".d-engine-tmp-20-1/inner")).unwrap();

    super::remove_leftovers_blocking(&path_mgr_over(dir.path())).unwrap();

    assert!(
        dir.path().join("snapshot-10-1.tar.gz").exists(),
        "recorded archive kept"
    );
    assert!(
        dir.path().join("snapshot-10-1.meta").exists(),
        "its record kept"
    );
    for name in leftover_files.iter().copied().chain([".d-engine-tmp-20-1"]) {
        assert!(
            !dir.path().join(name).exists(),
            "leftover {name} must be removed"
        );
        assert!(
            logs_contain(name),
            "the removal of {name} must be logged with its name"
        );
    }
    assert_eq!(catalog_over(dir.path()).latest(), Some(metadata(10, 1)));
}

/// A record that cannot be decoded: the disk was damaged, or a later version wrote it. This is
/// not something a power loss leaves, so it is not repaired.
///
/// Purpose: the record and its archive stay on disk for someone to look at.
#[tokio::test]
#[traced_test]
async fn test_remove_leftovers_keeps_an_undecodable_record_and_its_archive() {
    let dir = tempdir().unwrap();
    write_snapshot(dir.path(), 10, 1);
    fs::write(dir.path().join("snapshot-20-1.tar.gz"), b"archive").unwrap();
    fs::write(dir.path().join("snapshot-20-1.meta"), b"not a record").unwrap();

    catalog_over(dir.path()).remove_leftovers().await.unwrap();

    assert!(
        dir.path().join("snapshot-20-1.meta").exists(),
        "undecodable record kept"
    );
    assert!(
        dir.path().join("snapshot-20-1.tar.gz").exists(),
        "its archive kept"
    );
    assert!(!logs_contain("removing a leftover snapshot file"));
}

/// Purpose: a node that never made a snapshot has no snapshot directory, and startup must not
/// fail because of it.
#[tokio::test]
async fn test_remove_leftovers_without_a_snapshots_directory_succeeds() {
    let dir = tempdir().unwrap();
    catalog_over(&dir.path().join("snapshots")).remove_leftovers().await.unwrap();
}

/// Purpose: the async entry point removes leftovers the same way, off the async worker thread.
#[tokio::test]
async fn test_remove_leftovers_removes_an_unrecorded_archive() {
    let dir = tempdir().unwrap();
    write_snapshot(dir.path(), 10, 1);
    fs::write(dir.path().join("snapshot-20-1.tar.gz"), b"archive").unwrap();

    catalog_over(dir.path()).remove_leftovers().await.unwrap();

    assert!(!dir.path().join("snapshot-20-1.tar.gz").exists());
    assert!(dir.path().join("snapshot-10-1.tar.gz").exists());
}

/// Purpose: recording a snapshot over an earlier record of the same snapshot leaves exactly the
/// archive and its record: the new record replaces the old one and no temporary record is left.
#[tokio::test]
async fn test_publish_replaces_a_record_and_leaves_no_temporary_file() {
    let dir = tempdir().unwrap();
    write_snapshot(dir.path(), 10, 1);

    catalog_over(dir.path()).publish(&metadata(10, 1)).await.unwrap();

    let mut names: Vec<String> = fs::read_dir(dir.path())
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    assert_eq!(names, ["snapshot-10-1.meta", "snapshot-10-1.tar.gz"]);
    assert_eq!(catalog_over(dir.path()).latest(), Some(metadata(10, 1)));
}

/// A temporary file a power loss left mid-write. Snapshot files are written under random names
/// such as `.d-engine-tmp-AbC123`, so the name says nothing about what the file was.
///
/// Purpose: startup removes it like any other unrecorded file.
#[test]
#[traced_test]
fn test_remove_leftovers_removes_a_randomly_named_temporary_file() {
    let dir = tempdir().unwrap();
    write_snapshot(dir.path(), 10, 1);
    fs::write(
        dir.path().join(".d-engine-tmp-AbC123"),
        b"half of an archive",
    )
    .unwrap();

    super::remove_leftovers_blocking(&path_mgr_over(dir.path())).unwrap();

    assert!(!dir.path().join(".d-engine-tmp-AbC123").exists());
    assert!(logs_contain(".d-engine-tmp-AbC123"));
    assert!(dir.path().join("snapshot-10-1.tar.gz").exists());
    assert!(dir.path().join("snapshot-10-1.meta").exists());
}

/// The snapshots directory can be a disk of its own, and an ext4 disk has a `lost+found` directory
/// that only root may touch. An operator may keep other files there too.
///
/// Purpose: startup deletes only names the engine writes. Deleting anything else would destroy
/// files it does not own, or fail on `lost+found` and stop the node from starting.
#[test]
fn test_remove_leftovers_keeps_files_the_engine_did_not_write() {
    let dir = tempdir().unwrap();
    write_snapshot(dir.path(), 10, 1);
    fs::create_dir(dir.path().join("lost+found")).unwrap();
    fs::create_dir(dir.path().join("temp-backup")).unwrap();
    for name in ["notes.txt", "snapshot-notes.txt", ".tmpAbC123"] {
        fs::write(dir.path().join(name), b"written by an operator").unwrap();
    }
    fs::write(dir.path().join("snapshot-20-1.tar.gz"), b"unrecorded").unwrap();

    super::remove_leftovers_blocking(&path_mgr_over(dir.path())).unwrap();

    for name in [
        "lost+found",
        "temp-backup",
        "notes.txt",
        "snapshot-notes.txt",
        ".tmpAbC123",
    ] {
        assert!(dir.path().join(name).exists(), "{name} is not the engine's");
    }
    assert!(
        !dir.path().join("snapshot-20-1.tar.gz").exists(),
        "a leftover of the engine is still removed"
    );
    assert_eq!(catalog_over(dir.path()).latest(), Some(metadata(10, 1)));
}

/// The snapshot path cannot be listed: here it is a file, in production it can be a directory
/// without read permission or a failing disk.
///
/// Purpose: startup cleanup and prune report it. Taking it for an empty directory would hide the
/// fault, and the node would run as if it had no snapshot.
#[tokio::test]
async fn test_cleanup_fails_when_the_snapshot_directory_cannot_be_listed() {
    let dir = tempdir().unwrap();
    let not_a_directory = dir.path().join("snapshots");
    fs::write(&not_a_directory, b"").unwrap();
    let catalog = catalog_over(&not_a_directory);

    assert!(catalog.remove_leftovers().await.is_err());
    assert!(catalog.prune(1).await.is_err());
}
