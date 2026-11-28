//! Runs d-engine's shared `StorageEngine` contract suite against the sled adapter, so it is held
//! to the same durability and ordering rules as the built-in engines.

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use async_trait::async_trait;
use d_engine::Error;
use d_engine::state_machine_test::copy_storage_dir;
use d_engine::storage_engine_test::{StorageEngineBuilder, StorageEngineTestSuite};
use tempfile::TempDir;

use crate::SledStorageEngine;

/// Every `build()` opens a new directory; `reopen()` opens the last one again, which is how the
/// suite simulates a restart: the previous engine is dropped before it reopens.
struct SledStorageEngineBuilder {
    dir: TempDir,
    builds: AtomicUsize,
}

impl SledStorageEngineBuilder {
    fn new() -> Self {
        Self {
            dir: TempDir::new().unwrap(),
            builds: AtomicUsize::new(0),
        }
    }

    fn current_dir(&self) -> PathBuf {
        let n = self.builds.load(Ordering::SeqCst);
        self.dir.path().join(format!("sled-{n}"))
    }
}

#[async_trait]
impl StorageEngineBuilder for SledStorageEngineBuilder {
    type Engine = SledStorageEngine;

    async fn build(&self) -> Result<Arc<Self::Engine>, Error> {
        self.builds.fetch_add(1, Ordering::SeqCst);
        self.reopen().await
    }

    async fn reopen(&self) -> Result<Arc<Self::Engine>, Error> {
        Ok(Arc::new(SledStorageEngine::new(self.current_dir(), 1)?))
    }

    // The files exactly as they are on disk now, opened without closing the live engine.
    async fn build_from_crash_image(&self) -> Result<Option<Arc<Self::Engine>>, Error> {
        let image = self.dir.path().join("crash-image");
        let _ = std::fs::remove_dir_all(&image);
        copy_storage_dir(&self.current_dir(), &image)?;
        Ok(Some(Arc::new(SledStorageEngine::new(image, 1)?)))
    }

    async fn cleanup(&self) -> Result<(), Error> {
        Ok(())
    }
}

/// The adapter must satisfy the whole shared contract.
#[tokio::test]
async fn test_sled_storage_engine_passes_contract_suite() -> Result<(), Error> {
    StorageEngineTestSuite::run_all_tests(SledStorageEngineBuilder::new()).await
}
