//! The engine's own record of the snapshots this node holds.
//!
//! A snapshot is an archive `snapshot-{index}-{term}.tar.gz` in the snapshots directory. Next to
//! it the engine keeps `snapshot-{index}-{term}.meta`: the snapshot's metadata (boundary and
//! checksum). The record is written only once the archive is complete and, on a follower, only
//! once the snapshot has been installed. An archive without a record is not a snapshot this node
//! can vouch for, so it is ignored.

use std::io::Write;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use d_engine_proto::server::storage::SnapshotMetadata;
use parking_lot::RwLock;
use prost::Message;
use tracing::error;
use tracing::warn;

use crate::Result;
use crate::SnapshotError;
use crate::SnapshotPathManager;
use crate::StorageError;
use crate::snapshot::utils::atomic_file::AtomicFile;

const RECORD_EXTENSION: &str = "meta";

/// The newest snapshot this node holds, kept in memory and backed by the records on disk.
#[derive(Debug)]
pub(crate) struct SnapshotCatalog {
    path_mgr: Arc<SnapshotPathManager>,
    latest: RwLock<Option<SnapshotMetadata>>,
}

impl SnapshotCatalog {
    /// Reads the records on disk. Done once, when the node starts.
    pub(crate) fn open(path_mgr: Arc<SnapshotPathManager>) -> Self {
        let latest = Self::scan(&path_mgr);
        Self {
            path_mgr,
            latest: RwLock::new(latest),
        }
    }

    /// Metadata of the newest snapshot this node holds, if any.
    pub(crate) fn latest(&self) -> Option<SnapshotMetadata> {
        self.latest.read().clone()
    }

    /// Records `metadata` next to the archive of that snapshot, which must already be in place.
    ///
    /// The record is written to a temporary file, synced, then renamed, so a crash leaves the old
    /// record or the new one, never a partial file.
    pub(crate) async fn publish(
        &self,
        metadata: &SnapshotMetadata,
    ) -> Result<()> {
        let last_included = metadata.last_included.ok_or_else(|| {
            SnapshotError::OperationFailed("Missing last_included in snapshot metadata".into())
        })?;
        let record = record_path(&self.path_mgr.final_snapshot_path(&last_included));
        let bytes = metadata.encode_to_vec();
        tokio::task::spawn_blocking(move || write_record(&record, &bytes))
            .await
            .map_err(|e| StorageError::IoError(std::io::Error::other(e.to_string())))?
            .map_err(StorageError::IoError)?;

        let mut latest = self.latest.write();
        let is_newest = latest.as_ref().and_then(|m| m.last_included).is_none_or(|current| {
            (last_included.index, last_included.term) >= (current.index, current.term)
        });
        if is_newest {
            *latest = Some(metadata.clone());
        }
        Ok(())
    }

    /// Deletes snapshots this node no longer needs.
    ///
    /// Keeps the newest `retain` recorded snapshots (at least 1). Also deletes unrecorded archives
    /// that are not newer than the newest recorded one; a newer one may still be installing.
    pub(crate) async fn prune(
        &self,
        retain: u64,
    ) -> Result<()> {
        let path_mgr = self.path_mgr.clone();
        tokio::task::spawn_blocking(move || prune_blocking(&path_mgr, retain))
            .await
            .map_err(|e| StorageError::IoError(std::io::Error::other(e.to_string())))?
            .map_err(|e| StorageError::IoError(e).into())
    }

    /// Deletes the files the engine left in the snapshot directory, except the recorded snapshots.
    /// Startup only: nothing may be installing or sending a snapshot.
    pub(crate) async fn remove_leftovers(&self) -> Result<()> {
        let path_mgr = self.path_mgr.clone();
        tokio::task::spawn_blocking(move || remove_leftovers_blocking(&path_mgr))
            .await
            .map_err(|e| StorageError::IoError(std::io::Error::other(e.to_string())))?
            .map_err(|e| StorageError::IoError(e).into())
    }

    fn scan(path_mgr: &SnapshotPathManager) -> Option<SnapshotMetadata> {
        match recorded(path_mgr) {
            Ok(mut recorded) => recorded.pop().map(|snapshot| snapshot.metadata),
            Err(e) => {
                error!(%e, "cannot list the snapshot directory; starting with no snapshot");
                None
            }
        }
    }
}

/// A recorded snapshot: its metadata and the archive it describes.
struct RecordedSnapshot {
    metadata: SnapshotMetadata,
    boundary: (u64, u64),
    archive: PathBuf,
}

/// The entries of `dir`. A directory that does not exist yet has none; any other error is returned.
fn list_dir(dir: &Path) -> std::io::Result<Vec<std::fs::DirEntry>> {
    match std::fs::read_dir(dir) {
        Ok(entries) => entries.collect(),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Vec::new()),
        Err(e) => Err(e),
    }
}

/// Every snapshot with a valid record and an archive, oldest first.
fn recorded(path_mgr: &SnapshotPathManager) -> std::io::Result<Vec<RecordedSnapshot>> {
    let mut snapshots = Vec::new();
    for entry in list_dir(&path_mgr.base_dir)? {
        let path = entry.path();
        if path.extension().is_none_or(|e| e != RECORD_EXTENSION) {
            continue;
        }
        let bytes = match std::fs::read(&path) {
            Ok(bytes) => bytes,
            Err(e) => {
                error!(?path, %e, "ignoring unreadable snapshot record");
                continue;
            }
        };
        let metadata = match SnapshotMetadata::decode(bytes.as_slice()) {
            Ok(metadata) => metadata,
            Err(e) => {
                error!(?path, %e, "ignoring undecodable snapshot record");
                continue;
            }
        };
        let Some(last_included) = metadata.last_included else {
            error!(?path, "ignoring snapshot record without a boundary");
            continue;
        };
        let archive = path_mgr.final_snapshot_path(&last_included);
        if record_path(&archive) != path {
            warn!(
                ?path,
                ?last_included,
                "ignoring snapshot record whose name disagrees with its boundary"
            );
            continue;
        }
        if !archive.exists() {
            continue;
        }
        snapshots.push(RecordedSnapshot {
            metadata,
            boundary: (last_included.index, last_included.term),
            archive,
        });
    }
    snapshots.sort_by_key(|snapshot| snapshot.boundary);
    Ok(snapshots)
}

fn prune_blocking(
    path_mgr: &SnapshotPathManager,
    retain: u64,
) -> std::io::Result<()> {
    let recorded = recorded(path_mgr)?;
    let Some(newest) = recorded.last().map(|snapshot| snapshot.boundary) else {
        return Ok(());
    };

    let delete_from = recorded.len().saturating_sub(retain as usize);
    for snapshot in &recorded[..delete_from] {
        remove_if_present(&snapshot.archive)?;
        remove_if_present(&record_path(&snapshot.archive))?;
    }

    // Archives without a record that can no longer matter.
    let recorded_archives: Vec<&PathBuf> = recorded.iter().map(|s| &s.archive).collect();
    for entry in list_dir(&path_mgr.base_dir)? {
        let path = entry.path();
        if !entry.file_type()?.is_file() || recorded_archives.contains(&&path) {
            continue;
        }
        let Some(boundary) = archive_boundary(&path, &path_mgr.snapshot_prefix) else {
            continue;
        };
        if boundary <= newest {
            remove_if_present(&path)?;
        }
    }
    Ok(())
}

fn remove_leftovers_blocking(path_mgr: &SnapshotPathManager) -> std::io::Result<()> {
    let entries = list_dir(&path_mgr.base_dir)?;
    let paths: Vec<PathBuf> = entries.iter().map(|e| e.path()).collect();
    for entry in entries {
        let path = entry.path();
        // Delete only what the engine writes: a mounted disk also holds files that are not ours.
        let name = entry.file_name().to_string_lossy().into_owned();
        let ours = [
            path_mgr.snapshot_prefix.as_str(),
            path_mgr.temp_prefix.as_str(),
            ".tmp",
        ]
        .into_iter()
        .any(|prefix| name.starts_with(prefix));
        if !ours {
            continue;
        }
        // A record, readable or not, and the archive it names are kept.
        let is_record = path.extension().is_some_and(|e| e == RECORD_EXTENSION);
        if is_record || paths.contains(&record_path(&path)) {
            continue;
        }

        warn!(?path, "removing a leftover snapshot file at startup");
        if entry.file_type()?.is_dir() {
            std::fs::remove_dir_all(&path)?;
        } else {
            remove_if_present(&path)?;
        }
    }
    Ok(())
}

/// `snapshot-{index}-{term}.tar.gz` -> `(index, term)`; anything else is not an archive.
fn archive_boundary(
    path: &Path,
    prefix: &str,
) -> Option<(u64, u64)> {
    let stem = path.file_name()?.to_str()?.strip_suffix(".tar.gz")?;
    let (index, term) = stem.strip_prefix(prefix)?.split_once('-')?;
    Some((index.parse().ok()?, term.parse().ok()?))
}

fn remove_if_present(path: &Path) -> std::io::Result<()> {
    match std::fs::remove_file(path) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(e),
        _ => Ok(()),
    }
}

/// `snapshot-5-1.tar.gz` is recorded in `snapshot-5-1.meta`.
fn record_path(archive: &Path) -> PathBuf {
    let name = archive.file_name().and_then(|n| n.to_str()).unwrap_or_default();
    let stem = name.strip_suffix(".tar.gz").unwrap_or(name);
    archive.with_file_name(format!("{stem}.{RECORD_EXTENSION}"))
}

fn write_record(
    record: &Path,
    bytes: &[u8],
) -> std::io::Result<()> {
    let mut file = AtomicFile::create_in(record.parent().unwrap_or(Path::new(".")))?;
    file.file_mut().write_all(bytes)?;
    file.publish(record)
}

#[cfg(test)]
#[path = "catalog_test.rs"]
mod tests;
