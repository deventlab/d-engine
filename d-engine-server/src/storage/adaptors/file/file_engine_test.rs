use std::sync::Arc;

use async_trait::async_trait;
use d_engine_core::Error;
use d_engine_core::state_machine_test::copy_storage_dir;
use d_engine_core::storage_engine_test::StorageEngineBuilder;
use d_engine_core::storage_engine_test::StorageEngineTestSuite;
use d_engine_proto::common::Entry;
use prost::Message;
use tempfile::TempDir;
use tracing_test::traced_test;

use super::FileStorageEngine;

struct FileStorageEngineBuilder {
    temp_dir: TempDir,
    // How many times `build()` ran: every build gets its own directory.
    builds: std::sync::atomic::AtomicUsize,
}

impl FileStorageEngineBuilder {
    fn new(temp_dir: TempDir) -> Self {
        Self {
            temp_dir,
            builds: std::sync::atomic::AtomicUsize::new(0),
        }
    }

    /// The directory the last `build()` used.
    fn current_dir(&self) -> std::path::PathBuf {
        let n = self.builds.load(std::sync::atomic::Ordering::SeqCst);
        self.temp_dir.path().join(format!("storage_engine_{n}"))
    }
}

#[async_trait]
impl StorageEngineBuilder for FileStorageEngineBuilder {
    type Engine = FileStorageEngine;

    async fn build(&self) -> Result<Arc<Self::Engine>, Error> {
        self.builds.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.reopen().await
    }

    async fn reopen(&self) -> Result<Arc<Self::Engine>, Error> {
        Ok(Arc::new(FileStorageEngine::new(self.current_dir())?))
    }

    async fn build_from_crash_image(&self) -> Result<Option<Arc<Self::Engine>>, Error> {
        let image = self.temp_dir.path().join("storage_engine_crash_image");
        let _ = std::fs::remove_dir_all(&image);
        copy_storage_dir(&self.current_dir(), &image)?;
        Ok(Some(Arc::new(FileStorageEngine::new(image)?)))
    }

    /// Overwrites the protobuf bytes of the record holding entry `index` with 0xFF, which do not
    /// decode. The 8-byte length in front of it stays, so the records after it are still framed.
    async fn damage_entry(
        &self,
        index: u64,
    ) -> Result<bool, Error> {
        let path = self.current_dir().join("logs").join("log.data");
        let mut bytes = std::fs::read(&path)?;
        let mut pos = 0;
        while pos + 8 <= bytes.len() {
            let len = u64::from_be_bytes(bytes[pos..pos + 8].try_into().unwrap()) as usize;
            let data = pos + 8..pos + 8 + len;
            let entry = Entry::decode(&bytes[data.clone()]).expect("the log is intact before");
            if entry.index == index {
                bytes[data].fill(0xFF);
                std::fs::write(&path, bytes)?;
                return Ok(true);
            }
            pos = pos + 8 + len;
        }
        panic!("entry {index} is not in {}", path.display());
    }

    async fn cleanup(&self) -> Result<(), Error> {
        // TempDir automatically cleans up when dropped, so no need for explicit cleanup
        Ok(())
    }
}

#[tokio::test]
#[traced_test]
async fn test_file_storage_engine() -> Result<(), Error> {
    let temp_dir = TempDir::new()?;
    StorageEngineTestSuite::run_all_tests(FileStorageEngineBuilder::new(temp_dir)).await
}

/// Opens an engine in `dir` holding entries 1..=`last`, flushed, and closes it. Returns the log file.
async fn write_log(
    dir: &std::path::Path,
    last: u64,
) -> std::path::PathBuf {
    use d_engine_core::StorageEngine;
    let engine = FileStorageEngine::new(dir.to_path_buf()).unwrap();
    let entries = (1..=last)
        .map(|i| Entry {
            index: i,
            term: 1,
            payload: None,
        })
        .collect();
    engine.persist_entries(entries).await.unwrap();
    engine.flush().unwrap();
    dir.join("logs").join("log.data")
}

/// A power loss can cut the last write short. That record is dropped and cut from the file, so an
/// entry appended after the restart is read back after the next one. Without the cut, the new
/// entry lands behind the broken bytes and the next restart cannot read past them.
#[tokio::test]
async fn test_torn_last_record_is_cut_and_the_log_keeps_working() {
    use d_engine_core::StorageEngine;
    let dir = TempDir::new().unwrap();
    let file = write_log(dir.path(), 5).await;
    let len = std::fs::metadata(&file).unwrap().len();
    std::fs::OpenOptions::new()
        .write(true)
        .open(&file)
        .unwrap()
        .set_len(len - 3)
        .unwrap();

    let engine = FileStorageEngine::new(dir.path().to_path_buf()).unwrap();
    assert_eq!(
        engine.last_index(),
        4,
        "the torn entry 5 is dropped, 1..=4 stay"
    );
    engine
        .persist_entries(vec![Entry {
            index: 5,
            term: 2,
            payload: None,
        }])
        .await
        .unwrap();
    engine.flush().unwrap();
    drop(engine);

    let engine = FileStorageEngine::new(dir.path().to_path_buf()).unwrap();
    assert_eq!(
        engine.last_index(),
        5,
        "the entry written after the restart must be readable"
    );
    assert_eq!(engine.get_entries(5..=5).unwrap()[0].term, 2);
}

/// A power loss can leave the file longer than its data, the extra bytes all zero. They are not a
/// record and are dropped; an empty record would otherwise decode as an entry with index 0.
#[tokio::test]
async fn test_zero_filled_tail_is_dropped() {
    use d_engine_core::StorageEngine;
    let dir = TempDir::new().unwrap();
    let file = write_log(dir.path(), 5).await;
    let len = std::fs::metadata(&file).unwrap().len();
    std::fs::OpenOptions::new()
        .write(true)
        .open(&file)
        .unwrap()
        .set_len(len + 64)
        .unwrap();

    let engine = FileStorageEngine::new(dir.path().to_path_buf()).unwrap();
    assert_eq!(engine.last_index(), 5);
    assert_eq!(engine.get_entries(1..=5).unwrap().len(), 5);
    assert_eq!(
        std::fs::metadata(&file).unwrap().len(),
        len,
        "the zeros must be cut from the file, or later appends land behind them"
    );
}

/// A power loss in the middle of a batch can leave the last record's length written but its
/// bytes not, and the file longer than its data, the extra bytes all zero. Only zeros follow the
/// broken record, so nothing valid can: it is a torn tail, cut off like any other. Treating it as
/// damage in the middle would stop the node from starting, on every restart.
#[tokio::test]
async fn test_torn_record_followed_by_zeros_is_cut() {
    use d_engine_core::StorageEngine;
    let dir = TempDir::new().unwrap();
    let file = write_log(dir.path(), 4).await;
    let end_of_4 = std::fs::metadata(&file).unwrap().len();
    std::fs::remove_dir_all(dir.path()).unwrap();
    let file = write_log(dir.path(), 5).await;

    // Keep the length of entry 5, break its bytes, then add the zeros.
    let mut bytes = std::fs::read(&file).unwrap();
    bytes[end_of_4 as usize + 8..].fill(0xFF);
    bytes.extend([0u8; 64]);
    std::fs::write(&file, bytes).unwrap();

    let engine = FileStorageEngine::new(dir.path().to_path_buf())
        .expect("a torn record followed by zeros must not stop the node from starting");
    assert_eq!(
        engine.last_index(),
        4,
        "the torn entry 5 is dropped, 1..=4 stay"
    );
    assert_eq!(engine.get_entries(1..=4).unwrap().len(), 4);
    assert_eq!(
        std::fs::metadata(&file).unwrap().len(),
        end_of_4,
        "the torn record and the zeros must be cut, or later appends land behind them"
    );
}

/// A damaged length in the middle of the log is damage, not a torn tail: entry 3 still follows
/// it, so cutting the file there would drop a flushed entry without anyone knowing (#498). The
/// length is set to zero, which still points inside the file; a damaged length that points past
/// the end looks like a torn tail, a limit of records that carry no checksum.
#[tokio::test]
async fn test_damaged_length_in_the_middle_fails_to_open() {
    let dir = TempDir::new().unwrap();
    let file = write_log(dir.path(), 1).await;
    let start_of_2 = std::fs::metadata(&file).unwrap().len() as usize;
    std::fs::remove_dir_all(dir.path()).unwrap();
    let file = write_log(dir.path(), 3).await;

    let mut bytes = std::fs::read(&file).unwrap();
    bytes[start_of_2..start_of_2 + 8].fill(0);
    std::fs::write(&file, bytes).unwrap();

    let err = FileStorageEngine::new(dir.path().to_path_buf()).expect_err(
        "a damaged length with entry 3 after it must fail to open, not drop entries 2..=3",
    );
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidData, "{err}");
}
