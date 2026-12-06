use d_engine_core::storage_engine_test::EntryAt;
use std::sync::Arc;
use std::sync::Mutex;

use async_trait::async_trait;
use bytes::Bytes;
use d_engine_core::Error;
use d_engine_core::StorageEngine;
use d_engine_core::storage_engine_test::StorageEngineBuilder;
use d_engine_core::storage_engine_test::StorageEngineTestSuite;
use d_engine_proto::client::write_command::Insert;
use d_engine_proto::common::Entry;
use prost::Message;
use tempfile::TempDir;
use tracing::debug;
use tracing_test::traced_test;

use super::*;

pub struct RocksDBStorageEngineBuilder {
    temp_dir: TempDir,
    // How many times `build()` ran: every build gets its own directory.
    builds: std::sync::atomic::AtomicUsize,
    // Partner SM kept alive alongside storage; must be dropped before the next build().
    sm: Mutex<Option<RocksDBStateMachine>>,
    // Partner SM of the crash image; keeps its database open as long as the image is in use.
    image_sm: Mutex<Option<RocksDBStateMachine>>,
}

impl RocksDBStorageEngineBuilder {
    pub fn new() -> Self {
        let temp_dir = TempDir::new().unwrap();
        Self {
            temp_dir,
            builds: std::sync::atomic::AtomicUsize::new(0),
            sm: Mutex::new(None),
            image_sm: Mutex::new(None),
        }
    }

    /// The directory the last `build()` used.
    fn current_dir(&self) -> std::path::PathBuf {
        let n = self.builds.load(std::sync::atomic::Ordering::SeqCst);
        self.temp_dir.path().join(format!("rocksdb-{n}"))
    }
}

#[async_trait]
impl StorageEngineBuilder for RocksDBStorageEngineBuilder {
    type Engine = RocksDBStorageEngine;

    async fn build(&self) -> Result<Arc<Self::Engine>, Error> {
        self.builds.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.reopen().await
    }

    async fn reopen(&self) -> Result<Arc<Self::Engine>, Error> {
        // Drop old SM so Arc<DB> refcount falls to 0 and RocksDB releases the lock.
        {
            *self.sm.lock().unwrap() = None;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;

        let (engine, sm) = open_rocksdb(self.current_dir())?;
        *self.sm.lock().unwrap() = Some(sm);

        // Ensure the engine is fully initialized before returning
        engine.flush()?;
        Ok(Arc::new(engine))
    }

    async fn build_from_crash_image(&self) -> Result<Option<Arc<Self::Engine>>, Error> {
        *self.image_sm.lock().unwrap() = None;
        let image = self.temp_dir.path().join("rocksdb-crash-image");
        let _ = std::fs::remove_dir_all(&image);
        d_engine_core::state_machine_test::copy_storage_dir(&self.current_dir(), &image)?;
        let (engine, sm) = open_rocksdb(&image)?;
        *self.image_sm.lock().unwrap() = Some(sm);
        Ok(Some(Arc::new(engine)))
    }

    /// Overwrites the stored value of entry `index` with 0xFF bytes, which do not decode. The
    /// engine is closed, so the log database is opened directly.
    async fn damage_entry(
        &self,
        index: u64,
    ) -> Result<bool, Error> {
        let path = self.current_dir().join(super::STORAGE_DIR);
        let db = rocksdb::DB::open_cf(&rocksdb::Options::default(), &path, [LOG_CF, META_CF])
            .expect("open the closed log database");
        let cf = db.cf_handle(LOG_CF).expect("log column family");
        let key = index.to_be_bytes();
        let len = db.get_cf(&cf, key).unwrap().expect("entry is stored").len();
        db.put_cf(&cf, key, vec![0xFF; len]).unwrap();
        db.flush_cf(&cf).unwrap();
        Ok(true)
    }

    async fn cleanup(&self) -> Result<(), Error> {
        *self.sm.lock().unwrap() = None;
        *self.image_sm.lock().unwrap() = None;
        let delay = if std::env::var("CI").is_ok() {
            std::time::Duration::from_millis(500)
        } else {
            std::time::Duration::from_millis(100)
        };
        tokio::time::sleep(delay).await;
        Ok(())
    }
}

#[tokio::test]
#[traced_test]
async fn test_rocksdb_storage_engine() -> Result<(), Error> {
    let builder = RocksDBStorageEngineBuilder::new();
    StorageEngineTestSuite::run_all_tests(builder).await
}

#[tokio::test]
#[traced_test]
async fn test_rocksdb_performance() -> Result<(), Error> {
    let builder = RocksDBStorageEngineBuilder::new();
    let engine = builder.build().await?;

    // Performance test: persist 10,000 entries
    let start = std::time::Instant::now();
    let entries = (1..=10000)
        .map(|i| Entry {
            index: i,
            term: i,
            payload: Some(create_test_command_payload(i)),
        })
        .collect();

    engine.persist_entries(entries).await?;
    let duration = start.elapsed();

    debug!("Persisted 10,000 entries in {duration:?}");
    assert!(
        duration.as_millis() < 1000,
        "Should persist 10k entries in <1s"
    );

    builder.cleanup().await?;
    Ok(())
}

fn make_entry(
    index: u64,
    term: u64,
) -> Entry {
    Entry {
        index,
        term,
        payload: None,
    }
}

async fn build_engine() -> (Arc<RocksDBStorageEngine>, tempfile::TempDir) {
    let temp_dir = tempfile::TempDir::new().unwrap();
    let path = temp_dir.path().join("rocksdb");
    let (engine, _sm) = open_rocksdb(&path).unwrap();
    (Arc::new(engine), temp_dir)
}

/// A term conflict replaces the tail with `truncate` then `persist_entries`.
///
/// Verifies the three invariants of the replacement:
///   1. Entries before from_index are untouched
///   2. Old entries at from_index and beyond are gone
///   3. New entries replace them correctly, last_index reflects new tail
#[tokio::test]
#[traced_test]
async fn test_truncate_then_persist_removes_stale_tail_and_stores_new_entries() {
    let (engine, _dir) = build_engine().await;

    // Arrange: [1(t1), 2(t1), 3(t1), 4(t1), 5(t1)]
    engine
        .persist_entries((1..=5).map(|i| make_entry(i, 1)).collect())
        .await
        .unwrap();

    // Act: conflict at index=3, new suffix [3(t2), 4(t2)] — entry 5 must vanish
    engine.truncate(3).await.unwrap();
    engine.persist_entries(vec![make_entry(3, 2), make_entry(4, 2)]).await.unwrap();

    // Entries before conflict are unchanged
    assert_eq!(engine.entry_at(1).unwrap().unwrap().term, 1);
    assert_eq!(engine.entry_at(2).unwrap().unwrap().term, 1);
    // New entries present with correct term
    assert_eq!(engine.entry_at(3).unwrap().unwrap().term, 2);
    assert_eq!(engine.entry_at(4).unwrap().unwrap().term, 2);
    // Stale tail removed
    assert!(
        engine.entry_at(5).unwrap().is_none(),
        "entry 5 must be removed"
    );
    assert_eq!(engine.last_index(), 4);
}

fn create_test_command_payload(index: u64) -> d_engine_proto::common::EntryPayload {
    // Create a simple insert command
    let key = Bytes::from(format!("key_{index}").into_bytes());
    let value = Bytes::from(format!("value_{index}").into_bytes());

    let insert = Insert { key, value };
    let operation = d_engine_proto::client::write_command::Operation::Insert(insert);
    let write_cmd = d_engine_proto::client::WriteCommand {
        operation: Some(operation),
    };

    d_engine_proto::common::EntryPayload {
        payload: Some(d_engine_proto::common::entry_payload::Payload::Command(
            write_cmd.encode_to_vec().into(),
        )),
    }
}

/// Purpose: the Raft log database does not run with `atomic_flush`. It exists for the state
/// machine, whose data and `last_applied` live in two column families. With it on in the log
/// database, a flush triggered by the busy log column family would flush the metadata column family
/// as well, for no benefit.
///
/// RocksDB records the options a database was opened with in its `OPTIONS-*` file, so the setting
/// is read back from there instead of being assumed.
#[test]
fn test_log_database_opens_without_atomic_flush() {
    let dir = tempfile::TempDir::new().expect("dir");
    let _storage = RocksDBStorageEngine::new(dir.path()).expect("open");

    let options_file = std::fs::read_dir(dir.path())
        .expect("read db dir")
        .filter_map(Result::ok)
        .map(|e| e.path())
        .filter(|p| p.file_name().is_some_and(|n| n.to_string_lossy().starts_with("OPTIONS-")))
        .max()
        .expect("RocksDB writes an OPTIONS file when it opens a database");
    let text = std::fs::read_to_string(options_file).expect("read options");

    assert!(
        text.contains("atomic_flush=false"),
        "atomic_flush must be off for the Raft log database"
    );
}

/// Writes `value` under `key` in column family `cf` of the database at `path`, the way a
/// damaged disk would leave it. The engine on that path must be closed first.
fn write_raw(
    path: &std::path::Path,
    cf: &str,
    key: &[u8],
    value: &[u8],
) {
    let db = rocksdb::DB::open_cf(&rocksdb::Options::default(), path, [LOG_CF, META_CF])
        .expect("open the closed database");
    db.put_cf(&db.cf_handle(cf).expect("column family"), key, value)
        .expect("write raw bytes");
}

/// A hard state that does not decode is reported as invalid data. Treating it as missing would
/// let the node start believing it never voted, so it could vote twice in one term.
#[test]
fn test_load_hard_state_reports_bytes_that_do_not_decode_as_invalid_data() {
    let dir = TempDir::new().unwrap();
    drop(RocksDBStorageEngine::new(dir.path()).unwrap());
    write_raw(dir.path(), META_CF, b"hard_state", &[0xff, 0xff, 0xff]);

    let engine = RocksDBStorageEngine::new(dir.path()).unwrap();
    let err = engine.load_hard_state().unwrap_err();

    assert_eq!(err.kind(), std::io::ErrorKind::InvalidData, "got: {err:?}");
}

/// A purge boundary that does not decode is reported as invalid data. Treating it as missing
/// would let the node believe nothing was purged and serve a log with a hole.
#[test]
fn test_load_purge_boundary_reports_bytes_that_do_not_decode_as_invalid_data() {
    let dir = TempDir::new().unwrap();
    drop(RocksDBStorageEngine::new(dir.path()).unwrap());
    write_raw(dir.path(), META_CF, b"purge_boundary", &[0xff, 0xff, 0xff]);

    let engine = RocksDBStorageEngine::new(dir.path()).unwrap();
    let err = engine.load_purge_boundary().unwrap_err();

    assert_eq!(err.kind(), std::io::ErrorKind::InvalidData, "got: {err:?}");
}

/// A log record that does not decode is reported as invalid data, never skipped: a skipped
/// record is a hole in the log that the node would replicate as if nothing were missing.
#[test]
fn test_get_entries_reports_a_record_that_does_not_decode_as_invalid_data() {
    let dir = TempDir::new().unwrap();
    drop(RocksDBStorageEngine::new(dir.path()).unwrap());
    write_raw(dir.path(), LOG_CF, &1u64.to_be_bytes(), &[0xff, 0xff, 0xff]);

    let engine = RocksDBStorageEngine::new(dir.path()).unwrap();
    let err = engine.get_entries(1..=1).unwrap_err();

    assert_eq!(err.kind(), std::io::ErrorKind::InvalidData, "got: {err:?}");
}
