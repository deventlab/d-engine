//! An in-memory state machine the harness owns: it shows what each node has applied, and it can
//! lose power, keeping only what the last checkpoint wrote.
//!
//! Snapshot files are read and written with `std::fs`, on the calling thread: `tokio::fs` hands
//! the work to a thread pool whose timing the seed does not control.

use std::collections::BTreeMap;
use std::hash::Hash;
use std::hash::Hasher;
use std::io;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;

use async_trait::async_trait;
use bytes::Buf;
use bytes::BufMut;
use bytes::Bytes;
use d_engine_core::ApplyEntry;
use d_engine_core::ApplyResult;
use d_engine_core::BatchOp;
use d_engine_core::Command;
use d_engine_core::StateMachine;
use d_engine_proto::common::LogId;
use d_engine_proto::server::storage::SnapshotMetadata;

/// The one file a snapshot directory holds. The engine gives every export its own directory, so
/// a fixed name never collides.
const SNAPSHOT_FILE: &str = "snapshot";

/// The data and the position of the last entry it contains. Checkpoints, power losses and
/// snapshots always copy both together, so they always describe the same entry.
#[derive(Debug, Clone, Default)]
struct SmInner {
    data: BTreeMap<Bytes, Bytes>,
    /// Digest of `data`, updated whenever `data` changes.
    data_digest: u64,

    /// Log index -> Key. Only `Insert` is recorded: the driver sends nothing else.
    positions: BTreeMap<u64, Bytes>,

    last_applied: LogId,
}

/// Everything behind one lock: a read during a snapshot install sees the old state or the new
/// one, never a mix.
#[derive(Debug, Default)]
struct State {
    /// What the node has applied.
    live: SmInner,
    /// What is on the disk: `live` as of the last checkpoint or snapshot install.
    durable: SmInner,
}

/// In-memory [`StateMachine`] for simulation.
///
/// A clone is a handle to the same state, not a copy: the engine takes the state machine by
/// value, so the driver keeps a clone to read what the node has applied.
#[derive(Debug, Default, Clone)]
pub struct MemStateMachine {
    state: Arc<Mutex<State>>,
}

impl MemStateMachine {
    /// An empty state machine: a node that has applied nothing.
    pub fn new() -> Self {
        Self::default()
    }

    /// Writes what has been applied to the disk. The driver calls it at moments the seed picks,
    /// as a real state machine flushes when it decides to.
    pub fn checkpoint(&self) {
        let mut state = self.state.lock().unwrap();
        state.durable = state.live.clone();
    }

    /// The state machine a node finds after a power loss: both copies are this one's `durable`.
    /// This one is left as it is; drop it.
    pub fn power_loss(&self) -> Self {
        let state = self.state.lock().unwrap();
        Self {
            state: Arc::new(Mutex::new(State {
                live: state.durable.clone(),
                durable: state.durable.clone(),
            })),
        }
    }

    /// A digest of the applied data, for comparing nodes at the same applied index. Keys and
    /// values are hashed with their lengths, so ("ab", "c") and ("a", "bc") differ.
    pub fn digest(&self) -> u64 {
        self.state.lock().unwrap().live.data_digest
    }

    /// Log index -> key of every `Insert` this node has applied.
    pub fn positions(&self) -> BTreeMap<u64, Bytes> {
        self.state.lock().unwrap().live.positions.clone()
    }

    /// The applied index and the [`Self::digest`] of the data, read under one lock. The engine
    /// applies on its own thread, so two separate reads could fall on either side of an apply
    /// and pair an index with data from another moment.
    pub fn applied_and_digest(&self) -> (u64, u64) {
        let state = self.state.lock().unwrap();
        (state.live.last_applied.index, state.live.data_digest)
    }
}

fn digest_of(data: &BTreeMap<Bytes, Bytes>) -> u64 {
    let mut hasher = std::hash::DefaultHasher::new();
    for (key, value) in data {
        key.hash(&mut hasher);
        value.hash(&mut hasher);
    }
    hasher.finish()
}

/// Each pair as: key length (u64, big-endian), key, value length, value.
fn encode(data: &BTreeMap<Bytes, Bytes>) -> Vec<u8> {
    let mut buf = Vec::new();
    for (key, value) in data {
        buf.put_u64(key.len() as u64);
        buf.put_slice(key);
        buf.put_u64(value.len() as u64);
        buf.put_slice(value);
    }
    buf
}

/// The inverse of [`encode`]. A file cut short or carrying a length past its end is an error,
/// never a smaller state: installing part of a snapshot would lose data without a trace.
fn decode(mut bytes: Bytes) -> io::Result<BTreeMap<Bytes, Bytes>> {
    let mut data = BTreeMap::new();
    while bytes.has_remaining() {
        let key = take_field(&mut bytes)?;
        let value = take_field(&mut bytes)?;
        data.insert(key, value);
    }
    Ok(data)
}

/// One length-prefixed field. Checks the length against what is left before reading, so a bad
/// length fails here instead of allocating or panicking.
fn take_field(bytes: &mut Bytes) -> io::Result<Bytes> {
    if bytes.remaining() < 8 {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "snapshot cut inside a length",
        ));
    }
    let len = bytes.get_u64();
    if len > bytes.remaining() as u64 {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            format!("snapshot field of {len} bytes, {} left", bytes.remaining()),
        ));
    }
    Ok(bytes.split_to(len as usize))
}

fn snapshot_file(dir: &Path) -> PathBuf {
    dir.join(SNAPSHOT_FILE)
}

#[async_trait]
impl StateMachine for MemStateMachine {
    /// A clean shutdown writes everything out.
    fn close(&self) -> io::Result<()> {
        self.checkpoint();
        Ok(())
    }

    fn get(
        &self,
        key_buffer: &[u8],
    ) -> io::Result<Option<Bytes>> {
        Ok(self.state.lock().unwrap().live.data.get(key_buffer).cloned())
    }

    /// All keys under one lock. The default calls `get` once per key, so a snapshot installed
    /// between two calls would return values from two different states.
    fn get_multi(
        &self,
        keys: &[Bytes],
    ) -> io::Result<Vec<Option<Bytes>>> {
        let state = self.state.lock().unwrap();
        Ok(keys.iter().map(|key| state.live.data.get(key).cloned()).collect())
    }

    async fn apply_chunk(
        &self,
        chunk: &[ApplyEntry],
    ) -> io::Result<Vec<ApplyResult>> {
        let mut state = self.state.lock().unwrap();
        let live = &mut state.live;
        let mut results = Vec::with_capacity(chunk.len());
        for entry in chunk {
            let succeeded = match &entry.command {
                Command::Noop => true,
                Command::Insert { key, value } => {
                    live.data.insert(key.clone(), value.clone());
                    let again = live.positions.insert(entry.index, key.clone());
                    assert!(again.is_none(), "index {} applied twice", entry.index);
                    true
                }
                Command::Delete { key } => {
                    live.data.remove(key);
                    true
                }
                Command::CompareAndSwap {
                    key,
                    expected,
                    value,
                } => {
                    let matches = live.data.get(key) == expected.as_ref();
                    if matches {
                        live.data.insert(key.clone(), value.clone());
                    }
                    matches
                }
                Command::Batch { ops } => {
                    for op in ops {
                        match op {
                            BatchOp::Insert { key, value } => {
                                live.data.insert(key.clone(), value.clone());
                            }
                            BatchOp::Delete { key } => {
                                live.data.remove(key);
                            }
                        }
                    }
                    true
                }
            };
            results.push(ApplyResult {
                index: entry.index,
                succeeded,
            });
            live.last_applied = LogId {
                term: entry.term,
                index: entry.index,
            };
        }
        live.data_digest = digest_of(&live.data);
        Ok(results)
    }

    fn last_applied(&self) -> LogId {
        self.state.lock().unwrap().live.last_applied
    }

    /// Replaces the whole state with the snapshot's, durable at once: the entries it covers may
    /// already be gone from the log, so a power loss must not take the node back behind it.
    async fn apply_snapshot_from_file(
        &self,
        metadata: &SnapshotMetadata,
        snapshot_path: PathBuf,
    ) -> io::Result<()> {
        let position = metadata
            .last_included
            .ok_or_else(|| io::Error::other("snapshot metadata has no last_included"))?;
        // Read and decode before taking the lock: reads go on meanwhile and see the old state.
        let data = decode(Bytes::from(std::fs::read(snapshot_file(&snapshot_path))?))?;
        let data_digest = digest_of(&data);
        let installed = SmInner {
            data,
            data_digest,
            positions: BTreeMap::new(),
            last_applied: position,
        };

        let mut state = self.state.lock().unwrap();
        state.durable = installed.clone();
        state.live = installed;
        Ok(())
    }

    /// Exports `live`. The engine checks the returned position against `last_applied()` read
    /// before and after the call, so exporting the checkpointed copy would get rejected.
    async fn generate_snapshot_data(
        &self,
        new_snapshot_dir: PathBuf,
    ) -> io::Result<LogId> {
        // Data and position from one moment, then the lock is released before the file I/O.
        let live = self.state.lock().unwrap().live.clone();
        std::fs::create_dir_all(&new_snapshot_dir)?;
        std::fs::write(snapshot_file(&new_snapshot_dir), encode(&live.data))?;
        Ok(live.last_applied)
    }
}
