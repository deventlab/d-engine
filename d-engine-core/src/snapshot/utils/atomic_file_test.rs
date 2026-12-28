use std::fs;
use std::io::Write;
use std::path::Path;

use super::AtomicFile;
use super::MockDisk;

/// The names of the entries in `dir`, sorted.
fn names(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    names
}

/// Purpose: after `publish` the final name holds the complete new content, replacing what was
/// there, and the temporary file is gone.
#[test]
fn test_publish_replaces_the_destination_and_leaves_only_it() {
    let dir = tempfile::tempdir().unwrap();
    let dest = dir.path().join("snapshot-1-1.tar.gz");
    fs::write(&dest, b"old").unwrap();

    let mut file = AtomicFile::create_in(dir.path()).unwrap();
    file.file_mut().write_all(b"new and complete").unwrap();
    file.publish(&dest).unwrap();

    assert_eq!(fs::read(&dest).unwrap(), b"new and complete");
    assert_eq!(names(dir.path()), ["snapshot-1-1.tar.gz"]);
}

/// A write that is abandoned before `publish`: the process gave up, or an error ended it.
///
/// Purpose: the destination is untouched and no temporary file is left behind.
#[test]
fn test_dropping_without_publish_leaves_the_destination_and_no_temporary_file() {
    let dir = tempfile::tempdir().unwrap();
    let dest = dir.path().join("snapshot-1-1.tar.gz");
    fs::write(&dest, b"old").unwrap();

    let mut file = AtomicFile::create_in(dir.path()).unwrap();
    file.file_mut().write_all(b"half of something").unwrap();
    drop(file);

    assert_eq!(fs::read(&dest).unwrap(), b"old");
    assert_eq!(names(dir.path()), ["snapshot-1-1.tar.gz"]);
}

/// Purpose: the directory is created when it does not exist yet, as for a node's first snapshot.
#[test]
fn test_create_in_creates_a_missing_directory() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path().join("snapshots");

    let mut file = AtomicFile::create_in(&dir).unwrap();
    file.file_mut().write_all(b"first").unwrap();
    file.publish(&dir.join("snapshot-1-1.tar.gz")).unwrap();

    assert_eq!(fs::read(dir.join("snapshot-1-1.tar.gz")).unwrap(), b"first");
}

/// The final name is taken by a directory, so the rename fails.
///
/// Purpose: `publish` returns the error, the directory is left as it was, and the temporary file
/// is removed.
#[test]
fn test_failed_publish_leaves_the_destination_and_no_temporary_file() {
    let dir = tempfile::tempdir().unwrap();
    let dest = dir.path().join("snapshot-1-1.tar.gz");
    fs::create_dir_all(dest.join("inside")).unwrap();

    let mut file = AtomicFile::create_in(dir.path()).unwrap();
    file.file_mut().write_all(b"new").unwrap();

    assert!(file.publish(&dest).is_err());
    assert!(
        dest.join("inside").is_dir(),
        "the directory in the way is untouched"
    );
    assert_eq!(names(dir.path()), ["snapshot-1-1.tar.gz"]);
}

/// Purpose: two writes to the same destination at once each get their own temporary file, so one
/// cannot write into the other's.
#[test]
fn test_two_writes_in_flight_use_separate_temporary_files() {
    let dir = tempfile::tempdir().unwrap();
    let dest = dir.path().join("snapshot-1-1.tar.gz");

    let mut first = AtomicFile::create_in(dir.path()).unwrap();
    let mut second = AtomicFile::create_in(dir.path()).unwrap();
    first.file_mut().write_all(b"first").unwrap();
    second.file_mut().write_all(b"second").unwrap();
    assert_eq!(names(dir.path()).len(), 2, "two temporary files");

    first.publish(&dest).unwrap();
    second.publish(&dest).unwrap();

    assert_eq!(fs::read(&dest).unwrap(), b"second");
    assert_eq!(names(dir.path()), ["snapshot-1-1.tar.gz"]);
}

/// Purpose: `publish` syncs the file before it takes the final name and syncs the directory
/// after, once each. Without the first sync a power loss can leave the final name pointing at an
/// empty file; without the second the rename itself can be lost.
#[test]
fn test_publish_syncs_the_file_then_renames_then_syncs_the_directory() {
    let dir = tempfile::tempdir().unwrap();
    let dest = dir.path().join("snapshot-1-1.tar.gz");
    let mut disk = MockDisk::new();
    let mut order = mockall::Sequence::new();
    let seen = dest.clone();
    disk.expect_sync_file().times(1).in_sequence(&mut order).returning(move |_| {
        assert!(
            !seen.exists(),
            "the file must be synced before it takes the final name"
        );
        Ok(())
    });
    let seen = dest.clone();
    let parent = dir.path().to_path_buf();
    disk.expect_sync_dir()
        .times(1)
        .in_sequence(&mut order)
        .returning(move |synced| {
            assert_eq!(
                synced,
                parent.as_path(),
                "the directory holding the file is synced"
            );
            assert!(
                seen.exists(),
                "the directory must be synced after the rename"
            );
            Ok(())
        });

    let mut file = AtomicFile::create_in(dir.path()).unwrap();
    file.file_mut().write_all(b"content").unwrap();
    file.publish_with(&dest, &disk).unwrap();

    assert_eq!(fs::read(&dest).unwrap(), b"content");
}

/// The file cannot be synced, so its content may not be on the device.
///
/// Purpose: `publish` fails, and the final name never appears: a file that might not survive a
/// power loss is never published.
#[test]
fn test_publish_fails_and_publishes_nothing_when_the_file_sync_fails() {
    let dir = tempfile::tempdir().unwrap();
    let dest = dir.path().join("snapshot-1-1.tar.gz");
    let mut disk = MockDisk::new();
    disk.expect_sync_file()
        .returning(|_| Err(std::io::Error::other("injected sync failure")));
    disk.expect_sync_dir().never();

    let file = AtomicFile::create_in(dir.path()).unwrap();

    assert!(file.publish_with(&dest, &disk).is_err());
    assert!(!dest.exists());
    assert!(names(dir.path()).is_empty(), "no temporary file is left");
}

/// The directory cannot be synced after the rename, so the rename may not survive a power loss.
///
/// Purpose: `publish` reports the failure instead of returning success.
#[test]
fn test_publish_fails_when_the_directory_sync_fails() {
    let dir = tempfile::tempdir().unwrap();
    let dest = dir.path().join("snapshot-1-1.tar.gz");
    let mut disk = MockDisk::new();
    disk.expect_sync_file().returning(|_| Ok(()));
    disk.expect_sync_dir()
        .returning(|_| Err(std::io::Error::other("injected sync failure")));

    let file = AtomicFile::create_in(dir.path()).unwrap();

    assert!(file.publish_with(&dest, &disk).is_err());
}
