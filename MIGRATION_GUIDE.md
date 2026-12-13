# Migration Guide for d-engine

## For New Users

**Starting fresh with the latest version?** No migration needed - skip this guide and go to [Quick Start](./examples/quick-start/).

---

## Upgrading to v0.3.0: start with empty data directories

v0.3.0 cannot read data written by v0.2.x. There is no in-place upgrade and no migration tool: existing data is discarded.

Stop all nodes. Delete their data directories and any snapshot archives. Then start every node on v0.3.0 at the same time.

## Upgrading to v0.3.0: TTL Removed

- Remove calls to `put_with_ttl` and the `ttl_secs` field of `Command::Insert`. Implement key expiry in the layer above d-engine.
- Delete the `[raft.state_machine.lease]` section from your config files.
- Custom state machines: see [Upgrading to v0.3.0: your `StateMachine`](#upgrading-to-v030-your-statemachine).
- Proto: `WriteCommand.Insert.ttl_secs` (field 3) is removed. Regenerate your client code.
- A read that fails in the state machine now returns an error to the client instead of an empty result (before, it looked like "key not found"). Handle it in your client.

## Upgrading to v0.3.0: your `StateMachine`

The trait went from 17 methods to 8, and the engine now owns snapshots. Go through this list.

| If you have                                                                                                               | Do this                                                                                      |
| ------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------- |
| `start`, `is_running`, `len`, `is_empty`, `reset`, `entry_term`, `lease_background_cleanup`                               | Delete. Do `start`'s setup in your constructor. Keep `len` as a plain method if you need it. |
| `stop`, `close_storage`                                                                                                   | Delete `stop`. Rename `close_storage` to `close`.                                            |
| `update_last_applied`, `persist_last_applied`, `update_last_snapshot_metadata`, `save_hard_state`, `flush`, `flush_async` | Delete. The engine never called them.                                                        |
| `snapshot_metadata`, `persist_last_snapshot_metadata`                                                                     | Delete. The engine records the snapshots it holds.                                           |
| Methods that return `d_engine::Error`                                                                                     | Return `std::io::Result` (see Errors below).                                                 |
| `generate_snapshot_data(dir, last_included)`                                                                              | Drop `last_included`. Return the position of the last entry the exported data contains.      |
| A snapshot checksum, or stale / duplicate / conflict checks in `apply_snapshot_from_file`                                 | Delete. The engine does them and calls you only for a newer snapshot.                        |
| `Arc<MyStateMachine>` passed to the engine                                                                                | Pass `MyStateMachine` by value.                                                              |
| No `get_multi`                                                                                                            | Write one. Read every key from one view: a read transaction, a snapshot, or one lock.        |

**Errors.** Every method except `last_applied()`, which returns a `LogId` and cannot fail, returns `std::io::Result`. You no longer build `d_engine::Error` or `StorageError`. `?` works on an `io::Error` as is; convert any other error with `io::Error::other`:

```rust
// before
self.db.put(k, v).map_err(|e| StorageError::DbError(e.to_string()))?;

// after
self.db.put(k, v).map_err(io::Error::other)?;
```

The engine does not look at the error kind. A failed `apply_chunk` or `apply_snapshot_from_file` stops the node, which recovers from its replicas. A failed read fails only that read.

**What your state machine must guarantee**

1. After a restart, `last_applied()` is the last entry whose effects are durable. Write it in the same transaction as the data.
2. `generate_snapshot_data` creates the directory, exports a consistent view, and returns that view's position (not a separate counter: `apply_chunk` keeps running).
3. While `apply_snapshot_from_file` runs, a read returns the old state, the new state, or an error, never a mix. Afterwards `last_applied()` equals `metadata.last_included`.
4. `close()` persists and releases resources, and may be called twice. Do not rely on it for crash safety: it may not run if shutdown times out.

**Engine API**

```rust
// before
let sm = Arc::new(MyStateMachine::new()?);
EmbeddedEngine::<MyStorage, MyStateMachine>::start_custom(dir, storage, sm, None).await?;

// after
let sm = MyStateMachine::new()?;
EmbeddedEngine::start_custom(dir, storage, sm, None).await?;
```

- `EmbeddedEngine` and `EmbeddedClient` no longer have type parameters.
- `FileStateMachine::new` and `RocksDBStateMachine::new` return `std::io::Result<Self>` instead of `d_engine::Error`. Code that uses `?` keeps compiling; only code that matches on `d_engine::Error` variants from these constructors needs a change.
- If you read your own storage directly (for example `DLmdb`), share the storage handles behind an `Arc` inside a `Clone` state machine; give the engine one clone and keep the other.
- Embedded reads (`get_eventual`, lease reads) go through the ReadActor, as in standalone mode: one extra channel hop.
- Existing snapshot archives have no `.meta` record, so a node reports no snapshot until it builds its next one. The snapshot directory may contain only regular files and directories.

**Tests.** `StateMachineBuilder::build()` returns a state machine on new, empty storage. Implement the new `reopen()` to restart the same storage. `build_from_crash_image()` is optional and enables the crash-recovery test.

---

## Upgrading to v0.3.0: your `StorageEngine`

The Raft log and the hard state (current term and vote) are one trait now. Implement `StorageEngine` only.

| If you have                                                                                       | Do this                                                                                                                             |
| ------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------- |
| `impl LogStore for MyLogStore`                                                                    | Make it `impl StorageEngine for MyStorageEngine`; move the fields of `MyLogStore` into `MyStorageEngine`                            |
| `impl MetaStore for ...`                                                                          | Delete it. Move `save_hard_state` and `load_hard_state` into your `StorageEngine`                                                   |
| `type LogStore`, `fn log_store()`, `type MetaStore` and `fn meta_store()` in your `StorageEngine` | Delete them                                                                                                                         |
| `engine.log_store().persist_entries(..)` and similar calls                                        | Call the method on the engine: `engine.persist_entries(..)`                                                                         |
| `FileLogStore` or `RocksDBLogStore`                                                               | Use `FileStorageEngine` or `RocksDBStorageEngine`                                                                                   |
| `flush()` left to its default                                                                     | Implement it. Make log entries durable; `Ok(())` if your writes already are                                                         |
| `flush_async()`                                                                                   | Delete it. The engine never called it                                                                                               |
| `reset()`                                                                                         | Delete it. The engine never called it                                                                                               |
| `replace_range()`                                                                                 | Delete it. The engine now calls `truncate` then `persist_entries`; `truncate` past the last entry must leave `last_index` unchanged |
| `is_write_durable()` returning `false`                                                            | Delete it. `flush()` already does the sync                                                                                          |
| `is_write_durable()` returning `true`                                                             | Delete it, and make `flush()` return `Ok(())`: your writes are already on disk                                                      |
| Methods that return `d_engine::Error`                                                             | Return `std::io::Result`. Replace `StorageError::DbError(e.to_string())` with `io::Error::other(e)`                                 |

`save_hard_state` must be durable when it returns: the node answers a vote right after it and no `flush()` follows. Sync the write inside `save_hard_state`. `HardState::encode_to_vec()` and `HardState::decode()` give you an encoding that later versions can still read.

**Tests.** `StorageEngineBuilder::build()` returns an engine on new, empty storage. Implement the new `reopen()` to restart the same storage.

**Test suite feature.** If your `[dev-dependencies]` enable `__test_support` to reach `d_engine::storage_engine_test` or `d_engine::state_machine_test`, enable `test-suite` instead.

## Upgrading to v0.3.0: RocksDB unified mode removed

If you never set `[storage] unified_db = true`, only your configuration changes: delete the `[storage]` section if you have one, it is ignored. The data still starts empty, as above.

If you did, v0.3.0 cannot read the old data in `data_dir/db`, and there is no upgrade path: start v0.3.0 on an empty data directory.

| If you have                                   | Do this                                                                            |
| --------------------------------------------- | ---------------------------------------------------------------------------------- |
| `RocksDBUnifiedEngine::open(path)`            | `open_rocksdb(data_dir)`: it opens `data_dir/storage` and `data_dir/state_machine` |
| `[storage] unified_db = ...` in a config file | Delete it                                                                          |

## For v0.2.4 Users: Wire Protocol Changes in v0.3.0

v0.3.0 nodes and clients cannot talk to v0.2.4 ones. There is no rolling upgrade: stop the whole cluster, upgrade every node, then upgrade every client.

| Proto item                     | v0.2.4                        | v0.3.0                                                                                  |
| ------------------------------ | ----------------------------- | --------------------------------------------------------------------------------------- |
| `ClientResponse.metadata`      | field 4                       | field 5 (field 4 is now `scan_data`)                                                    |
| `HandleClientScan` response    | `ScanResponse`                | `ClientResponse`; the scan payload is the `ScanResults` message                         |
| `ChunkStatus`                  | `ACCEPTED = 0` … `FAILED = 4` | `CHUNK_STATUS_UNSPECIFIED = 0`, `CHUNK_STATUS_ACCEPTED = 1` … `CHUNK_STATUS_FAILED = 5` |
| `WriteCommand.Insert.ttl_secs` | field 3                       | removed, number 3 and the name are reserved                                             |
| `StreamSnapshot` RPC           | present                       | removed (see the learner snapshot section below)                                        |
| `PreVote` RPC                  | -                             | new                                                                                     |

Clients in other languages: regenerate your stubs from the v0.3.0 `.proto` files. Rust users get this by upgrading the crate.

---

## For v0.1.x Users: WAL Format Change

### What Changed

Starting from **v0.2.0**, the WAL (Write-Ahead Log) format for file-based state machines has changed to support **absolute expiration time semantics**.

**Old Format (pre-v0.2.0):**

```
Entry fields: ..., ttl_secs: u32 (4 bytes, relative TTL)
```

**New Format (v0.2.0+):**

```
Entry fields: ..., expire_at_secs: u64 (8 bytes, absolute expiration time in UNIX seconds)
```

### Why This Change?

- **Crash Safety**: Absolute expiration time ensures TTL correctness across restarts
- **Deterministic Semantics**: Matches industry-standard lease semantics (absolute expiry)
- **No TTL Reset**: TTL no longer resets on node restart

### Impact

**WAL files from pre-v0.2.0 are NOT compatible with v0.2.0+**

- Reading old WAL files will cause deserialization errors
- Node startup will fail if old WAL files are present

---

## Migration Strategies

### Option 1: Clean Start (Recommended for Development)

**Best for**: Development, testing, or non-production environments

1. **Backup your data** (optional, if you need to preserve state)
2. **Stop the node** gracefully
3. **Delete old WAL directory**:
   ```bash
   rm -rf /path/to/storage/wal/*
   ```
4. **Start with v0.2.0**

**Warning**: This will lose all uncommitted/unreplicated data in the WAL.

---

### Option 2: Rolling Upgrade (Production Cluster)

**Best for**: Production clusters with replication (3+ nodes)

Since d-engine uses Raft consensus, you can perform a rolling upgrade:

1. **Ensure cluster is healthy** (all nodes synchronized)
2. **For each node**:
   - Stop the node gracefully (ensure data is persisted)
   - Upgrade to v0.2.0
   - Clear WAL directory: `rm -rf /path/to/storage/wal/*`
   - Start the node (it will catch up from other nodes)
3. **Repeat** for all nodes one by one

The cluster will remain available during the upgrade (assuming you have 3+ nodes).

---

### Option 3: Snapshot-based Migration

**Best for**: Large WAL files or single-node setups

1. **On old version (pre-v0.2.0)**:
   - Trigger a snapshot to persist current state
   - Wait for snapshot to complete
   - Verify snapshot file exists: `/path/to/storage/snapshots/`
2. **Upgrade to v0.2.0**
3. **Clear WAL**: `rm -rf /path/to/storage/wal/*`
4. **Start node** - it will restore from the snapshot

---

## Verification After Migration

After upgrading, verify:

```bash
# Check node starts without errors
journalctl -u d-engine -f

# Verify TTL entries expire correctly
# (create a key with TTL and wait for expiration)

# Check logs for WAL-related errors
grep "WAL" /var/log/d-engine.log
```

---

## TTL Behavior Changes

| Aspect               | Old (pre-v0.2.0)            | New (v0.2.0+)             |
| -------------------- | --------------------------- | ------------------------- |
| TTL Storage          | Relative (seconds from now) | Absolute (UNIX timestamp) |
| After Restart        | TTL resets                  | TTL preserved             |
| WAL Replay           | All entries loaded          | Expired entries skipped   |
| Expiration Semantics | Relative TTL                | Absolute timestamp        |
| Crash Safe           | No                          | Yes                       |

---

## Need Help?

- **Documentation**: See [examples/](./examples/) for updated usage patterns
- **Issues**: Report migration issues on [GitHub Issues](https://github.com/deventlab/d-engine/issues)
- **Discussion**: Ask questions in [GitHub Discussions](https://github.com/deventlab/d-engine/discussions)

---

## Timeline

| Version       | WAL Format             | Wire Protocol                                                                               | Migration Required                                                                                                                                                                                   |
| ------------- | ---------------------- | ------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| v0.1.x        | Relative TTL           | Compatible                                                                                  | -                                                                                                                                                                                                    |
| v0.2.0–v0.2.2 | Absolute expiration    | Compatible                                                                                  | Yes (clear WAL from v0.1.x)                                                                                                                                                                          |
| v0.2.3        | Same as v0.2.0+        | **Incompatible**                                                                            | Yes (protobuf enum changes + API changes)                                                                                                                                                            |
| v0.2.4        | Same as v0.2.0+        | Compatible (additive)                                                                       | Yes (delete `snapshot/` — format changed to CF export)                                                                                                                                               |
| v0.3.0        | File SM format changed | **Incompatible** (proto field and enum renumbering; upgrade all nodes and clients together) | Yes (TTL removed; fresh data directory; custom SM: remove `entry_term()`, `lease_background_cleanup`, rename `close_storage()` to `close()`; use `start_node` instead of `start_custom_with_config`) |

---

## For v0.2.2 Users: Protobuf Enum Breaking Changes in v0.2.3

### What Changed

v0.2.3 introduces **breaking wire protocol changes** due to protobuf enum value shifts to comply with buf lint standards.

### Critical Impact

**Wire Protocol Incompatibility:**

- v0.2.3 nodes **CANNOT communicate** with v0.2.2 or earlier nodes
- No rolling upgrade possible - all cluster nodes must upgrade simultaneously
- Client SDKs must be upgraded to v0.2.3 to connect to upgraded clusters

### Enum Value Changes

#### NodeRole Enum

| Role      | Old Value | New Value | New Constant            |
| --------- | --------- | --------- | ----------------------- |
| -         | -         | 0         | `NODE_ROLE_UNSPECIFIED` |
| Follower  | 0         | 1         | `NODE_ROLE_FOLLOWER`    |
| Candidate | 1         | 2         | `NODE_ROLE_CANDIDATE`   |
| Leader    | 2         | 3         | `NODE_ROLE_LEADER`      |
| Learner   | 3         | 4         | `NODE_ROLE_LEARNER`     |

#### NodeStatus Enum

| Status     | Old Value | New Value | New Constant              |
| ---------- | --------- | --------- | ------------------------- |
| -          | -         | 0         | `NODE_STATUS_UNSPECIFIED` |
| Promotable | 0         | 1         | `NODE_STATUS_PROMOTABLE`  |
| ReadOnly   | 1         | 2         | `NODE_STATUS_READ_ONLY`   |
| Active     | 2         | 3         | `NODE_STATUS_ACTIVE`      |

#### ErrorCode Enum

| Error                  | Old Value | New Value | New Constant             |
| ---------------------- | --------- | --------- | ------------------------ |
| -                      | -         | 0         | `ERROR_CODE_UNSPECIFIED` |
| NotLeader              | 1         | 1         | `ERROR_CODE_NOT_LEADER`  |
| ... (others unchanged) |           |           |                          |

### Additional Protobuf Changes

- **Enum Prefixes**: All enum values now have proper prefixes (`NODE_ROLE_*`, `NODE_STATUS_*`, `ERROR_CODE_*`)
- **Field Naming**: All fields now use snake_case naming (`leader_id`, `prev_log_index`, `last_log_index`, etc.)

---

## Migration Steps for v0.2.2 → v0.2.3 Protobuf Changes

### Step 1: Update Configuration Files

Update any TOML configuration files that reference enum values:

**Old (v0.2.2):**

```toml
[cluster]
node_id = 1
role = 0        # Follower
status = 0      # Promotable
```

**New (v0.2.3):**

```toml
[cluster]
node_id = 1
role = 1        # NODE_ROLE_FOLLOWER
status = 1      # NODE_STATUS_PROMOTABLE
```

### Step 2: Upgrade All Cluster Nodes Simultaneously

**Breaking: No Rolling Upgrade Possible**

Since the wire protocol is incompatible, you must upgrade all nodes at once:

1. **Schedule maintenance window** (cluster will be unavailable during upgrade)
2. **Stop all nodes** in the cluster
3. **Upgrade binaries** to v0.2.3 on all nodes
4. **Update configuration files** (see Step 1)
5. **Start all nodes** simultaneously
6. **Verify cluster health** (check logs, run health checks)

**For Production Clusters:**

If you require high availability during upgrade:

1. **Set up a parallel v0.2.3 cluster** (new hardware/instances)
2. **Migrate data** to the new cluster (application-level migration)
3. **Switch traffic** to new cluster
4. **Decommission old cluster**

### Step 3: Upgrade Client SDKs

All client applications must upgrade their d-engine SDK to v0.2.3:

**Cargo.toml:**

```toml
[dependencies]
d-engine = { version = "0.2.3", features = ["client"] }
```

**Rebuild and redeploy** all client applications before connecting to upgraded cluster.

### Step 4: Verification

After upgrade, verify:

```bash
# Check all nodes started successfully
journalctl -u d-engine -f

# Verify cluster health
curl http://localhost:8080/health

# Test basic operations
d-engine-cli put test-key test-value
d-engine-cli get test-key
```

---

## For v0.2.2 Users: API Changes in v0.2.3

### What Changed

v0.2.3 introduces **breaking API changes** to unify client interfaces and improve developer experience.

### Breaking Changes

#### 1. Unified Client API Trait

**Old (v0.2.2):**

```rust
use d_engine::client::KvClient;
use d_engine::client::KvError;

async fn example(client: impl KvClient) -> Result<(), KvError> {
    // ...
}
```

**New (v0.2.3):**

```rust
use d_engine::client::ClientApi;
use d_engine::client::ClientApiError;

async fn example(client: impl ClientApi) -> Result<(), ClientApiError> {
    // ...
}
```

**Migration Steps:**

- Replace `KvClient` with `ClientApi` in trait bounds
- Replace `KvError` with `ClientApiError` in error handling
- Update imports: `use d_engine::client::{ClientApi, ClientApiError};`

---

#### 2. Default Persistence Strategy

**Old (v0.2.2):** Default = `MemFirst` (write to memory, async flush to disk)

**New (v0.2.3):** Default = `DiskFirst` (Raft protocol compliance)

**Migration:**

If you want to restore v0.2.2 behavior, add to config:

```toml
[raft.persistence]
persistence_strategy = "MemFirst"
```

**Warning:** `MemFirst` trades durability for performance. Only use in scenarios where data loss is acceptable.

---

### Non-Breaking Changes

- **CompareAndSwap (CAS)**: New atomic operation added
- **Drain-based batching**: Performance improvements (no API changes)
- **Client::refresh()**: New method for leader rediscovery

---

**Last Updated:** February 2026

---

## For v0.2.3 Users: `StateMachine::apply_chunk` Signature Change (#388)

If you implemented a **custom `StateMachine`**, update `apply_chunk`:

```rust
// Old (v0.2.3)
fn apply_chunk(&mut self, entries: Vec<Entry>) -> Result<(), ...>

// New (v0.2.4) — slice of ApplyEntry (decoded key/value/TTL)
fn apply_chunk(&mut self, entries: &[ApplyEntry]) -> Result<(), ...>
```

`ApplyEntry` carries decoded fields directly — no proto parsing needed in your impl.

---

## For v0.2.3 Users: API Surface Changes in v0.2.4 (#326)

### What Changed

v0.2.4 removes internal implementation details that were accidentally exposed as `pub`.
All removed items were internal — they were never part of the documented public API.

### Breaking Changes

#### 1. `EmbeddedClient::node_id()` removed

This method returned `client_id` (not a node ID), which was semantically incorrect.

```rust
// Old (v0.2.3) — broken semantics, removed
let id = client.node_id();

// New (v0.2.4) — use EmbeddedEngine instead
let id = engine.node_id();
```

#### 2. `GrpcClient` convenience methods now require `ClientApi` trait in scope

`get_linearizable()`, `get_lease()`, and `get_eventual()` are now only available via
the `ClientApi` trait. The return type is unified to `Option<Bytes>` (was `Option<ClientResult>`).

```rust
// Old (v0.2.3)
let result = client.get_linearizable("key").await?;
let value = result.map(|r| r.value); // extra unwrap needed

// New (v0.2.4) — add trait import, get Bytes directly
use d_engine_client::ClientApi;
let value = client.get_linearizable("key").await?; // Option<Bytes>
```

#### 3. `Node::set_rpc_ready()`, `is_rpc_ready()`, `ready_notifier()` removed from public API

These were internal lifecycle methods. Use `EmbeddedEngine::wait_ready()` instead.

```rust
// Old (v0.2.3)
node.set_rpc_ready(true);
let ready = node.is_rpc_ready();

// New (v0.2.4) — use the engine-level API
engine.wait_ready(Duration::from_secs(5)).await?;
```

#### 4. `Node::node_config` field is no longer public

```rust
// Old (v0.2.3)
let node_id = node.node_config.cluster.node_id;

// New (v0.2.4)
let node_id = node.node_id();
```

#### 5. `NodeBuilder::init()` is no longer public

Use the documented constructors instead.

```rust
// Old (v0.2.3)
NodeBuilder::init(config, shutdown_rx)

// New (v0.2.4)
NodeBuilder::new(None, shutdown_rx).node_config(config)
// or
NodeBuilder::from_cluster_config(cluster_config, shutdown_rx)
```

#### 6. `QuorumStatus` removed

This type was defined but never used. Remove any references to it.

#### 7. `ClientInner` and `ConnectionPool` no longer public

These are internal connection pool types. Use `Client` and `ClientBuilder` instead.

---

---

## For v0.2.3 Users: Snapshot Format Change in v0.2.4

### What Changed

v0.2.4 changes the internal snapshot format from **RocksDB checkpoint** (v0.2.3) to **CF export** (v0.2.4).
Existing v0.2.3 snapshots cannot be loaded by v0.2.4 nodes.

### Migration Steps

1. **Ensure the cluster is healthy** — all nodes synchronized before upgrading.
2. **Delete old snapshots before starting the upgraded node**:
   ```bash
   rm -rf /path/to/db_root_dir/snapshot/
   ```
3. **Upgrade to v0.2.4** — the node replays from WAL on first start.
4. **A new snapshot is created automatically** once the log-size threshold is reached.

> Ensure sufficient disk space for WAL replay. Nodes that have fallen far behind may trigger a snapshot install from the leader instead of local WAL replay.

---

## For v0.2.3 Users: Watch Behavior Change in v0.2.4 (#294)

### What Changed

Watch buffer overflow is no longer silent. When a per-watcher channel fills up, the server now:

1. Sends a `CANCELED` sentinel (`event_type = WATCH_EVENT_TYPE_CANCELED`, `error = WATCH_BUFFER_OVERFLOW`)
2. Unregisters the watcher — no further events are delivered on that stream

Previously, events were silently dropped and the watcher was silently unregistered with no client notification.

### Impact

**Non-breaking** — clients that handle stream close (`None` / `Status::UNAVAILABLE`) continue to work.
The `CANCELED` event simply provides early notification before the stream closes.

**Recommended**: update watch consumers to handle `CANCELED` for clean re-sync:

```rust
while let Some(event) = stream.next().await {
    match event {
        Ok(ev) if ev.event_type == WatchEventType::Canceled as i32 => {
            // buffer overflow: re-sync current state then re-register
            let current = client.read(ev.key.clone()).await?;
            process_snapshot(current);
            stream = client.watch(ev.key).await?;
        }
        Ok(ev) => handle_event(ev),
        Err(e) => return Err(e),
    }
}
```

See [Watch Feature Guide](https://docs.rs/d-engine/latest/d_engine/docs/server_guide/watch_feature/index.html) for details.

---

## For v0.2.4 Users: `StateMachine::entry_term()` Removed in v0.3.0 (#418)

### What Changed

The `entry_term()` method has been removed from the `StateMachine` trait. Term lookup belongs
to the Raft log layer, not the state machine — this was always an architectural layering issue.

### Impact

**Breaking for custom `StateMachine` implementations.**

If you implemented a custom `StateMachine`, delete the `entry_term` method from your impl block.
Built-in implementations (`FileStateMachine`, `RocksDBStateMachine`, `SledStateMachine`) are
already updated and require no changes.

```rust
// Old (v0.2.4) — delete this block
fn entry_term(&self, entry_id: u64) -> Option<u64> {
    Some(1)
}
```

Compilation will fail with "method not found in trait" if you forget to remove it.

---

## For v0.2.4 Users: Learner Initial-Snapshot PULL Path Removed in v0.3.0 (#436)

### What Changed

The learner's eager startup snapshot pull is removed. A new learner no longer calls
`Transport::request_snapshot_from_leader` to fetch a snapshot on startup; it relies on the leader's
PUSH replication loop instead (AppendEntries, or InstallSnapshot when its log falls behind the
purge boundary).

### Impact

**Breaking for custom `Transport` and `StateMachineHandler` implementations.**

Two trait methods are removed:

- `Transport::request_snapshot_from_leader(...)` — delete this method from any custom `Transport`.
- `StateMachineHandler::apply_snapshot_stream_from_leader(...)` — delete this method from any custom
  `StateMachineHandler`.

Compilation fails with "method ... is not a member of trait" until the custom implementation is
updated. The built-in implementations are already updated.

---

## For v0.2.4 Users: `start_custom_with_config` → `start_node()` (#415)

### What Changed

The public API now exposes `start_node()` directly instead of routing through a thin wrapper.

```rust
// Old (v0.2.4) — removed
EmbeddedEngine::start_custom_with_config(storage, sm, config).await?;

// New (v0.3.0)
EmbeddedEngine::start_node(config, storage, sm).await?;           // embedded
StandaloneEngine::start_node(config, storage, sm, shutdown_rx).await?;  // standalone
```

`start_node` calls `config.validate()` internally — callers may pass validated or unvalidated configs.

---

## For v0.2.4 Users: Snapshot Label Fix (#418)

### What Changed

Snapshot `last_included` was previously computed by subtracting `retained_log_entries`
from `last_applied`, introducing a label/data mismatch. Fixed: `last_included == last_applied`
always.

### Impact

Transparent — no action required. Nodes that installed snapshots with the old label may have
double-applied entries; upgrading to v0.3.0 prevents this from recurring. Existing snapshots
are compatible.

---

## For v0.2.4 Users: New `[raft.read_actor]` Config Section in v0.3.0 (#392)

This section is **optional** — both fields have defaults and existing configs work without changes.

```toml
[raft.read_actor]
# mpsc channel buffer for Eventual/LeaseRead fast path.
# Rule of thumb: ≥ 2× peak concurrent readers. Default: 512.
channel_capacity = 512

# Max reads drained per wakeup. Default: 100.
max_drain = 100
```

No migration action required unless you want to tune read concurrency.

---

## For v0.2.4 Users: `data_dir` moved out of config in v0.3.0

`data_dir` (formerly `db_root_dir`) is no longer a config file field. Pass it as an explicit argument to the engine constructor instead:

```rust,ignore
// Before (v0.2.4)
let engine = EmbeddedEngine::start_with("config.toml").await?;
// config.toml had [cluster] data_dir = "./db"

// After (v0.3.0)
let engine = EmbeddedEngine::start_with("./db", "config.toml").await?;
```

All engine constructors (`start`, `start_with`, `start_custom`, `start_node`, `run`, `run_with`, `run_custom`) now require `data_dir` as the first argument. Remove `[cluster] data_dir` / `[cluster] db_root_dir` from all config files — the entry is silently ignored if left in place, but it's misleading.

**`[cluster] log_dir`** is removed (it was validated but never consumed).

**`snapshots_dir`** is no longer configurable — always `data_dir/snapshots`.

---

## For v0.2.4 Users: `NodeBuilder` is no longer public in v0.3.0

Only affects code that plugged in a custom storage engine or state machine directly via `NodeBuilder`. If you used `EmbeddedEngine` or `StandaloneEngine`, no change needed.

```rust,ignore
// Before (v0.2.4)
let node = NodeBuilder::new(data_dir, None, shutdown_rx)
    .storage_engine(storage_engine)
    .state_machine(state_machine)
    .start()
    .await?;
node.run().await?;

// After (v0.3.0)
EmbeddedEngine::start_custom(data_dir, storage_engine, state_machine, None).await?;
// or, for a standalone gRPC server:
StandaloneEngine::run_custom(data_dir, storage_engine, state_machine, shutdown_rx, None).await?;
```

`start_custom`/`run_custom` cover the same ground — explicit `data_dir`, custom `StorageEngine`/`StateMachine`, optional config file.

---

**Last Updated:** August 2026
