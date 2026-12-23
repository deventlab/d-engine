use std::collections::BTreeMap;
use std::fs::File;
use std::fs::OpenOptions;
use std::fs::{self};
use std::io::Read;
use std::io::Seek;
use std::io::SeekFrom;
use std::io::Write;
use std::ops::RangeInclusive;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Mutex;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use async_trait::async_trait;
use d_engine_core::HardState;
use d_engine_core::StorageEngine;
use d_engine_proto::common::Entry;
use d_engine_proto::common::LogId;
use prost::Message;
use tracing::info;

// Constants for file structure
const HARD_STATE_FILE_NAME: &str = "hard_state.bin";
const PURGE_BOUNDARY_FILE_NAME: &str = "purge_boundary.bin";
const LOG_FILE_NAME: &str = "log.data";

/// All mutable state of the file storage engine, protected by a single Mutex.
///
/// Combining entries, file handle, and position index under one lock eliminates
/// the three-lock ordering problem, and readers never see a write half applied.
#[derive(Debug)]
struct FileStorageEngineInner {
    entries: BTreeMap<u64, Entry>,
    file: File,
    /// Maps log index to the file offset of the byte *after* the entry
    /// (i.e. the start of the next entry). truncate(from) sets file length to
    /// index_end_pos[from - 1], with no extra file read required.
    index_end_pos: BTreeMap<u64, u64>,
}

/// File-based Raft log storage
///
/// Stores log entries as individual files in a directory.
///
/// # Usage
///
/// ```rust,ignore
/// use d_engine_server::FileStorageEngine;
/// use std::path::PathBuf;
///
/// let engine = FileStorageEngine::new(PathBuf::from("/tmp/log"))?;
/// ```
///
/// # Performance
///
/// Suitable for development and testing. For production, consider using RocksDB storage engine
/// via the `rocksdb` feature.
#[derive(Debug)]
pub struct FileStorageEngine {
    data_dir: PathBuf,
    inner: Mutex<FileStorageEngineInner>,
    /// Cached last index for hot-path reads without locking.
    last_index: AtomicU64,
    /// Directory of the hard state file.
    meta_dir: PathBuf,
    /// The serialized hard state, kept in memory so a read does not touch the file.
    hard_state: Mutex<Option<Vec<u8>>>,
    /// The last purged entry, kept in memory; persisted in `meta_dir` by `purge`.
    purge_boundary: Mutex<Option<LogId>>,
}

impl FileStorageEngine {
    /// Creates new file-based storage engine: the log in `data_dir/logs`, the hard state in
    /// `data_dir/meta`.
    pub fn new(data_dir: PathBuf) -> std::io::Result<Self> {
        let log_dir = data_dir.join("logs");
        let meta_dir = data_dir.join("meta");

        // The nearest ancestor that already exists: every directory below it is created here.
        let data_dir_abs = std::path::absolute(&data_dir)?;
        let existing = data_dir_abs.ancestors().find(|p| p.exists()).map(Path::to_path_buf);

        fs::create_dir_all(&log_dir)?;
        fs::create_dir_all(&meta_dir)?;

        let log_file_path = log_dir.join(LOG_FILE_NAME);
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(log_file_path)?;

        // A new file or directory survives a power loss only once its entry in the parent
        // directory is synced. `logs` holds `log.data`; `data_dir` holds `logs` and `meta`; each
        // directory created above `data_dir` holds the next one down.
        sync_dir(&log_dir)?;
        for dir in data_dir_abs.ancestors() {
            sync_dir(dir)?;
            if Some(dir) == existing.as_deref() {
                break;
            }
        }

        let mut inner = FileStorageEngineInner {
            entries: BTreeMap::new(),
            file,
            index_end_pos: BTreeMap::new(),
        };

        let mut last_index = inner.load_from_file()?;

        // `purge` records the boundary before it rewrites the log, so a crash between the two
        // leaves entries at or below the boundary in the file. They are already purged: drop them.
        let purge_boundary = Self::load_purge_boundary_from_file(&meta_dir)?;
        if let Some(boundary) = purge_boundary
            && inner.entries.keys().next().is_some_and(|&first| first <= boundary.index)
        {
            inner.remove_up_to(boundary.index);
            last_index = inner.entries.keys().next_back().copied().unwrap_or(0);
        }

        let engine = Self {
            data_dir,
            inner: Mutex::new(inner),
            last_index: AtomicU64::new(last_index),
            meta_dir,
            hard_state: Mutex::new(None),
            purge_boundary: Mutex::new(purge_boundary),
        };
        engine.load_hard_state_from_file()?;

        Ok(engine)
    }

    /// Get the data directory path
    pub fn data_dir(&self) -> &Path {
        &self.data_dir
    }

    /// Read the purge boundary file, or `None` if `purge` never ran.
    ///
    /// A file that exists but does not decode is an error: the engine must not start believing
    /// nothing was purged.
    fn load_purge_boundary_from_file(meta_dir: &Path) -> std::io::Result<Option<LogId>> {
        let path = meta_dir.join(PURGE_BOUNDARY_FILE_NAME);
        if !path.exists() {
            return Ok(None);
        }
        let bytes = fs::read(&path)?;
        let boundary = LogId::decode(bytes.as_slice())
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
        Ok(Some(boundary))
    }

    /// Load the hard state from its file on startup.
    fn load_hard_state_from_file(&self) -> std::io::Result<()> {
        let hard_state_path = self.meta_dir.join(HARD_STATE_FILE_NAME);

        if hard_state_path.exists() {
            let mut file = File::open(hard_state_path)?;
            let mut buffer = Vec::new();
            file.read_to_end(&mut buffer)?;

            // A file that does not decode is an error: the node must not start believing it
            // never voted.
            HardState::decode(&buffer)
                .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
            *self.hard_state.lock().unwrap() = Some(buffer);
            info!("Loaded hard state from file");
        }

        Ok(())
    }

    /// Write the serialized hard state to its file.
    fn write_hard_state_file(
        &self,
        value: &[u8],
    ) -> std::io::Result<()> {
        // The vote must survive a crash and a power loss: replace the file atomically, synced to
        // disk, so a crash midway leaves the old hard state, never an empty or partial file.
        super::file_state_machine::write_file_atomically(
            &self.meta_dir.join(HARD_STATE_FILE_NAME),
            value,
        )?;
        Ok(())
    }

    #[allow(dead_code)]
    #[cfg(test)]
    pub(crate) fn reset_sync(&self) -> std::io::Result<()> {
        let mut inner = self.inner.lock().unwrap();
        inner.file.set_len(0)?;
        inner.file.seek(SeekFrom::Start(0))?;
        inner.file.flush()?;
        inner.entries.clear();
        inner.index_end_pos.clear();
        self.last_index.store(0, Ordering::SeqCst);
        Ok(())
    }
}

/// The entry in the record that starts at `pos`, and where the record ends; `None` if the record
/// is cut short, does not decode, or holds no entry (index 0 never exists in the log).
fn parse_record(
    buffer: &[u8],
    pos: usize,
) -> Option<(Entry, usize)> {
    let len_bytes = buffer.get(pos..pos + 8)?;
    let len = u64::from_be_bytes(len_bytes.try_into().expect("slice is exactly 8 bytes"));
    let end_pos = (pos + 8).checked_add(usize::try_from(len).ok()?)?;
    let entry = Entry::decode(buffer.get(pos + 8..end_pos)?).ok()?;
    (entry.index > 0).then_some((entry, end_pos))
}

/// Sync a directory so the entries it holds survive a power loss.
fn sync_dir(dir: &Path) -> std::io::Result<()> {
    #[cfg(unix)]
    File::open(dir)?.sync_all()?;
    Ok(())
}

impl FileStorageEngineInner {
    /// Load entries from file on startup. Returns the last index found.
    ///
    /// A record that does not parse is a write cut short by a power loss only when nothing valid
    /// can follow it: it runs past the end of the file, it is the last record, or only zeros
    /// follow it (a file extended without its data). Such a tail is cut off, so later appends do
    /// not land behind it. A record that does not parse anywhere else is damage, and loading
    /// fails: skipping it would leave a hole in the log that the node does not know about (#498).
    ///
    /// Records carry no checksum, so a damaged length that points past the end of the file looks
    /// like a torn tail, and damage that still decodes is accepted.
    fn load_from_file(&mut self) -> std::io::Result<u64> {
        self.file.seek(SeekFrom::Start(0))?;

        let mut buffer = Vec::new();
        self.file.read_to_end(&mut buffer)?;

        let mut pos = 0;
        let mut max_index = 0;

        while pos < buffer.len() {
            let Some((entry, end_pos)) = parse_record(&buffer, pos) else {
                let rest = &buffer[pos..];
                // Where the record ends if its length is right; `None` if the length is cut short.
                let declared_end = rest.get(..8).map(|len| {
                    8u64.saturating_add(u64::from_be_bytes(len.try_into().expect("8 bytes")))
                });
                // Cut short, last in the file, or running past its end: nothing valid follows.
                let nothing_follows = declared_end.is_none_or(|end| end >= rest.len() as u64);
                // Only zeros after where the record ends: the file grew but its data never landed.
                let zeros_follow = declared_end
                    .and_then(|end| rest.get(usize::try_from(end).ok()?..))
                    .is_some_and(|tail| tail.iter().all(|&b| b == 0));
                if nothing_follows || zeros_follow {
                    self.file.set_len(pos as u64)?;
                    self.file.sync_all()?;
                    break;
                }
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!(
                        "log record at byte {pos} is damaged and is not at the end of the file"
                    ),
                ));
            };
            let index = entry.index;
            self.entries.insert(index, entry);
            self.index_end_pos.insert(index, end_pos as u64);
            max_index = max_index.max(index);
            pos = end_pos;
        }

        Ok(max_index)
    }

    /// Write a pre-encoded entry to the file at the current end.
    /// Returns the file end position after writing (= end_pos for this entry).
    /// Does NOT flush — caller flushes once after the batch.
    fn write_encoded(
        &mut self,
        encoded: &[u8],
    ) -> std::io::Result<u64> {
        self.file.seek(SeekFrom::End(0))?;
        let len = encoded.len() as u64;
        self.file.write_all(&len.to_be_bytes())?;
        self.file.write_all(encoded)?;
        self.file.stream_position()
    }

    /// File end position of the last entry *before* `from_index`.
    /// Returns 0 if no such entry exists (truncate empties the file).
    fn end_pos_before(
        &self,
        from_index: u64,
    ) -> u64 {
        self.index_end_pos
            .range(..from_index)
            .next_back()
            .map(|(_, &pos)| pos)
            .unwrap_or(0)
    }

    /// Remove all in-memory state for indices <= up_to.
    fn remove_up_to(
        &mut self,
        up_to: u64,
    ) {
        let keys: Vec<u64> = self.entries.range(..=up_to).map(|(&k, _)| k).collect();
        for k in keys {
            self.entries.remove(&k);
            self.index_end_pos.remove(&k);
        }
    }

    /// Remove all in-memory state for indices >= from_index.
    fn remove_from_index(
        &mut self,
        from_index: u64,
    ) {
        let keys: Vec<u64> = self.entries.range(from_index..).map(|(&k, _)| k).collect();
        for k in keys {
            self.entries.remove(&k);
            self.index_end_pos.remove(&k);
        }
    }
}

#[async_trait]
impl StorageEngine for FileStorageEngine {
    async fn persist_entries(
        &self,
        entries: Vec<Entry>,
    ) -> std::io::Result<()> {
        if entries.is_empty() {
            return Ok(());
        }

        // Encode all entries before acquiring the lock (pure CPU work).
        let encoded: Vec<Vec<u8>> = entries.iter().map(|e| e.encode_to_vec()).collect();

        let mut max_index = 0;
        {
            let mut inner = self.inner.lock().unwrap();
            for (entry, enc) in entries.iter().zip(encoded.iter()) {
                let end_pos = inner.write_encoded(enc)?;
                inner.entries.insert(entry.index, entry.clone());
                inner.index_end_pos.insert(entry.index, end_pos);
                max_index = max_index.max(entry.index);
            }
            inner.file.flush()?;
        }

        self.last_index.store(max_index, Ordering::SeqCst);
        Ok(())
    }

    fn get_entries(
        &self,
        range: RangeInclusive<u64>,
    ) -> std::io::Result<Vec<Entry>> {
        let inner = self.inner.lock().unwrap();
        Ok(inner.entries.range(range).map(|(_, e)| e.clone()).collect())
    }

    async fn purge(
        &self,
        cutoff_index: LogId,
    ) -> std::io::Result<()> {
        let mut inner = self.inner.lock().unwrap();

        // Record the boundary before removing anything: a crash after this point leaves the
        // boundary with the old entries still in the file, which `new` drops. The other order
        // could lose the entries and the boundary together, and with them the term of the last
        // purged entry.
        super::file_state_machine::write_file_atomically(
            &self.meta_dir.join(PURGE_BOUNDARY_FILE_NAME),
            &cutoff_index.encode_to_vec(),
        )?;
        *self.purge_boundary.lock().unwrap() = Some(cutoff_index);

        // Replace the log file with one that holds only the kept entries: write a new file, sync
        // it, rename it over the old one. A crash leaves either the whole old log (the purged
        // entries come back and `new` drops them, the boundary is already recorded) or the whole
        // new one. Truncating the old file first would lose the kept entries in that window.
        let mut contents = Vec::new();
        let mut index_end_pos = BTreeMap::new();
        for (&index, entry) in inner.entries.range((cutoff_index.index + 1)..) {
            let encoded = entry.encode_to_vec();
            contents.extend_from_slice(&(encoded.len() as u64).to_be_bytes());
            contents.extend_from_slice(&encoded);
            index_end_pos.insert(index, contents.len() as u64);
        }
        let log_path = self.data_dir.join("logs").join(LOG_FILE_NAME);
        super::file_state_machine::write_file_atomically(&log_path, &contents)?;
        // The open handle still points at the replaced file.
        inner.file = OpenOptions::new().read(true).write(true).open(&log_path)?;
        inner.index_end_pos = index_end_pos;

        inner.entries.retain(|&index, _| index > cutoff_index.index);
        // Purging through the last entry leaves none stored; a restart would find 0 as well.
        if inner.entries.is_empty() {
            self.last_index.store(0, Ordering::SeqCst);
        }

        Ok(())
    }

    async fn truncate(
        &self,
        from_index: u64,
    ) -> std::io::Result<()> {
        let mut inner = self.inner.lock().unwrap();

        // Compute truncation point from end_pos index — no file read required.
        let truncate_to = inner.end_pos_before(from_index);
        inner.file.set_len(truncate_to)?;

        inner.remove_from_index(from_index);

        let new_last = inner.entries.keys().next_back().copied().unwrap_or(0);
        self.last_index.store(new_last, Ordering::SeqCst);

        Ok(())
    }

    fn save_hard_state(
        &self,
        state: &HardState,
    ) -> std::io::Result<()> {
        let serialized = state.encode_to_vec();

        // Held through the write: saves never share the temporary file, and the cache
        // only ever shows a value that reached disk.
        let mut cached = self.hard_state.lock().unwrap();
        self.write_hard_state_file(&serialized)?;
        *cached = Some(serialized);

        info!("Persisted hard state to file");
        Ok(())
    }

    fn load_hard_state(&self) -> std::io::Result<Option<HardState>> {
        match self.hard_state.lock().unwrap().as_deref() {
            Some(bytes) => {
                let state = HardState::decode(bytes)
                    .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
                info!("Loaded hard state from memory");
                Ok(Some(state))
            }
            None => {
                info!("No hard state found");
                Ok(None)
            }
        }
    }

    fn flush(&self) -> std::io::Result<()> {
        let t0 = std::time::Instant::now();
        let mut inner = self.inner.lock().unwrap();
        inner.file.flush()?;
        inner.file.sync_all()?;
        drop(inner);
        let ms = t0.elapsed().as_secs_f64() * 1000.0;
        metrics::histogram!("server.storage.file.flush_ms").record(ms);
        Ok(())
    }

    fn last_index(&self) -> u64 {
        self.last_index.load(Ordering::SeqCst)
    }

    fn load_purge_boundary(&self) -> std::io::Result<Option<LogId>> {
        Ok(*self.purge_boundary.lock().unwrap())
    }
}

impl Drop for FileStorageEngine {
    fn drop(&mut self) {
        if let Err(e) = self.flush() {
            tracing::error!("Failed to flush FileStorageEngine on drop: {}", e);
        } else {
            tracing::debug!("FileStorageEngine flushed successfully on drop");
        }
    }
}
