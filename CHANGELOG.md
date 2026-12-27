# Changelog

All notable changes to this project will be documented in this file.

---

## [v0.3.0] - 2026-XX-XX

### Upgrading from v0.2.4

- **No rolling upgrade.** v0.3.0 nodes and clients cannot talk to v0.2.4 ones: stop the whole cluster, upgrade every node, then every client.
- **Start from empty data directories.** v0.3.0 stores the term and vote in a new format and cannot read a v0.2.4 data directory. Delete snapshot archives made by older versions too. Existing data is discarded; there is no migration tool. See [MIGRATION_GUIDE.md](./MIGRATION_GUIDE.md#upgrading-to-v030-start-with-empty-data-directories).
- **Check your config file.** Some settings were renamed or removed, and two new checks can stop a node from starting. See Configuration below.
- **Custom `StorageEngine` or `StateMachine`?** Both traits changed. Follow [MIGRATION_GUIDE.md](./MIGRATION_GUIDE.md).

### Fixed

- **Critical: an acknowledged write could be lost on power loss** (#446). A write is now acknowledged only after a majority of nodes have it on disk, so a power loss can no longer undo a write the client was told succeeded. Writes take longer to acknowledge as a result; see the [Throughput Optimization Guide](./d-engine/src/docs/performance/throughput-optimization-guide.md) to tune `idle_flush_interval_ms`.
- **Critical: snapshots could make followers apply entries twice** (#418). A snapshot claimed to end before the data it contained, so a follower that installed it applied the last entries again and diverged from the cluster.
- **A node could vote twice in one term** (#423, #470). The term and vote are now on disk before a node answers a vote request, and a failed write stops the node.
- **Saved vote** (#516): the vote on disk now records only the vote this node cast, without the current leader id.
- **A leader cut off from the majority could keep serving reads** (#423). In clusters of five or more voters, one reachable follower was enough to keep its read lease. A leader now needs a quorum to answer its latest heartbeat.
- **Elections** (#423): a node isolated by a network partition no longer forces a healthy leader to step down when it returns; the first election starts at once instead of after two timeouts; the read lease starts only once the new leader's first entry is applied.
- **Raft log safety** (#400): a node that installs a snapshot drops its own entries after it; a follower stops instead of overwriting an entry it already committed; a node that crashed between installing a snapshot and purging its log repairs it at startup, or refuses to start when the log and the state machine disagree.
- **Storage and state machine fixes**:
  - RocksDB: a snapshot taken during writes could be ahead of its data (#400), and a crash during a purge could lose the term of the last purged entry (#470).
  - File state machine: lost values written as empty after a restart (#464); reported an old position after a crash (#400); a crash during a checkpoint could leave truncated files (#400).
  - The snapshot checksum now covers every file, including sub-directories (#400).
- **Write latency under load** (#422): every write waited for its own disk sync. Writes that arrive during a sync now share the next one.
- **`RaftNodeConfig::new()` started with an empty cluster** (#415): it now has the same default node as a config file.

### Added

- **Atomic multi-key writes** (#415): `client.batch(ops)` commits several inserts and deletes as one entry; they all succeed or all fail.
- **Start a node without a config file** (#415): `start_node(config, storage, state_machine)` on `EmbeddedEngine` and `StandaloneEngine`.
- **Faster reads** (#392): eventual and lease reads no longer go through the Raft loop; about 11–13% more reads per second with 100 concurrent clients.
- **Faster replication** (#407): the leader sends the next entries without waiting for the previous reply, and a follower merges entries that arrive together.
- **A leader that lost its majority rejects writes** (#423), with `NotLeader`, before anything is written, so the client can retry elsewhere. After `election_timeout_max x write_admission_election_timeout_multiple` (`[raft.backpressure]`, default `2`) it steps down.
- **Test suites for custom engines**: enable the `test-suite` feature in `[dev-dependencies]` to run `d_engine::storage_engine_test` and `d_engine::state_machine_test` against your implementation, including a restart after a crash.
- **Metrics** (#455) showing where a write waits between the client, the Raft loop and the state machine.

### Breaking changes

**Configuration**

- A node refuses to start when `election.election_timeout_min` is below 3 x `replication.rpc_append_entries_clock_in_ms` (defaults 500 / 100), or when `backpressure.max_pending_writes` / `max_pending_reads` is not above `batching.max_batch_size` (`0` means unlimited) (#423).
- `data_dir` is an argument of every engine constructor, no longer a config setting. Remove `[cluster] data_dir` and `[cluster] db_root_dir`.
- Removed: `cluster.log_dir`, `[raft.persistence] strategy` (#446), the `[storage]` section (#466), `[raft.metrics]`, `[raft.state_machine.lease]` (#464), `[raft.snapshot] enable` (#528). Snapshots are always on, and always in `data_dir/snapshots`.
- Renamed: `[raft] ordered_channel_capacity` is now `max_pending_append_responses` (#446); `read_actor_channel_capacity` / `read_actor_max_drain` move to `[raft.read_actor]`.
- Settings that were removed or renamed are ignored without an error: check that your values still apply.
- New: `[raft.persistence] shutdown_timeout_ms` and `raft.state_machine.shutdown_apply_timeout_ms` (default `5000` each) bound how long shutdown waits; `max_unpack_total_bytes`, `max_unpack_file_bytes` and `max_unpack_entries` in `[raft.snapshot]` limit what a received snapshot may unpack to (#477).

**Custom `StorageEngine`** (#470)

- One trait: `LogStore` and `MetaStore` are merged into `StorageEngine`, which now also saves the term and vote.
- `save_hard_state` must be durable when it returns. `flush` has no default and makes log entries durable. `last_index` is the last entry stored, or 0 when none is.
- Removed: `flush_async`, `reset`, `replace_range`, `entry`, `is_write_durable`; `load_purge_boundary` has no default.
- `HardState::encode_to_vec` and `HardState::decode` give you an encoding later versions can still read.
- `VotedFor` no longer has a `committed` field (#516): remove it where you build a `VotedFor`.

**Custom `StateMachine`** (#400, #418, #436, #455, #469)

- The trait has 8 methods instead of 17. Methods return `std::io::Result`. `close_storage` is now `close`, and `stop`, `entry_term` and the snapshot-metadata methods are gone.
- The engine takes the state machine by value, not `Arc`; `EmbeddedEngine` and `EmbeddedClient` have no type parameters.
- `apply_snapshot_from_file` is called only for a snapshot the engine decided to install.

**Client and protocol**

- Wire protocol: not compatible with v0.2.4 (see Upgrading). New RPC `PreVote`. `UpdateClusterConf` is removed (membership changes go through the Raft log).
- `scan_prefix` with an empty prefix returns `InvalidRequest` (#400).
- TTL is removed: `put_with_ttl`, the `Lease` trait and per-key expiry (#464). Key expiry belongs to the layer above d-engine. Lease reads are not affected.
- RocksDB unified single-database mode is removed (#466): the log and the state machine are always two databases, opened together by `open_rocksdb(data_dir)`.
- `NodeBuilder` is no longer public: use `EmbeddedEngine::start_custom` or `StandaloneEngine::run_custom`.
- Metrics from `d-engine-core` are prefixed `core.`.
- Rust 1.89 or newer is required.

### Changed

- **RocksDB starts with less memory** (#470): the default peak drops from about 1 GB to under 200 MB per node.
- **A node starts once a majority of the cluster is healthy** (#400), so one peer being down no longer blocks a restart.
- **A write can be applied twice across a leader change** (#423): a client that got `NotLeader`, `ProposeFailed` or `TermOutdated` may find its write committed anyway. Retry only idempotent writes until request deduplication lands.
- **Received snapshots are checked before they are unpacked** (#477): only regular files and directories inside the target directory, within the size limits above.
- **Known limitation** (#455): if you keep your own clone of `RocksDBStorageEngine` after `stop()`, reopening the same directory fails until you drop the clone.
- **RocksDB no longer uses direct I/O by default** (#490), so a data directory on a file system without it, such as tmpfs, can be opened. To turn it back on: `open_rocksdb_with_options(path, RocksDBOptions::default().direct_io(true))`, or `with_options` on `RocksDBStorageEngine` and `RocksDBStateMachine`.

---

## [v0.2.4] - 2026-05-23

### Added

- **Linearizable read lease fast path** (#390): When the leader holds a valid lease, `LinearizableRead` is served locally without a consensus round-trip. Raft lease clock fixed from `SystemTime` (wall-clock drift) to `Instant` (monotonic).

- **Watch: `prev_kv` + progress heartbeat** (#379): `WatchEvent.prev_kv` carries the pre-change value. Idle streams receive periodic `WatchEventType::Progress` events to confirm liveness without a key change.

- **`scan_prefix` API** (#378): `ClientApi::scan_prefix(prefix)` returns all KV pairs matching a prefix in a single read — intended for zero-race-window state re-sync after watch reconnection.

- **Async IO architecture — pipeline replication** (#334, #341, #342, #343, #345, #349, #350, #351):
  The Inbound event loop is now fully non-blocking under write load
  - `BufferedRaftLog` runs on a dedicated OS thread — WAL writes never steal tokio worker threads
  - `StateMachineWorker::apply_batch` is fully async — RocksDB apply no longer blocks the event loop
  - AppendEntries uses a **persistent bidirectional gRPC stream per peer** — eliminates per-batch connection overhead
  - Replication is pipelined: leader sends to all followers concurrently without stop-and-wait
  - Truncate and purge are offloaded from the Raft hot path

- **Cluster membership streaming** (#327, #328): Subscribe to real-time membership changes
  - `EmbeddedEngine::watch_membership()` — in-process `watch::Receiver<MembershipSnapshot>` (embedded mode)
  - `GrpcClient::watch_membership()` — gRPC server-side stream of `MembershipSnapshot` (standalone mode)
  - Stream delivers the current snapshot immediately on connect (no need to wait for the next change)
  - Each committed ConfChange (AddNode, Promote, Remove) pushes a new snapshot to all subscribers
  - Stream terminates with `UNAVAILABLE` on server shutdown — callers reconnect and resubscribe
  - `MembershipSnapshot` carries `members`, `learners`, and `committed_index` (idempotency key for deduplication after reconnect)

- **Watch: prefix watch and watcher limits** (#300):
  - `watch_prefix(prefix)` API for both embedded and gRPC clients — one watcher covers an entire key namespace (e.g. `/services/payment/`) without registering a per-key watcher
  - Prefix semantics: prefix must start and end with `/`; matching uses slash-boundary decomposition so `/services/payment/node1` matches `/services/payment/` but not `/services/payment`
  - `WatchConfig.max_watcher_count` — hard cap on total active watchers (exact + prefix); `register()` / `watch_prefix()` return `LimitExceeded` error once reached (default: effectively unlimited)
  - `WatchConfig.watcher_buffer_size` default raised from 10 → 256, reducing spurious `CANCELED` events under burst load
  - Every `WatchEvent` carries `revision: u64` (Raft applied index) — use it to detect missed events after reconnection
  - Architecture: two separate `DashMap`s (exact and prefix) — O(1) exact lookup, O(depth) prefix dispatch; no linear scan
  - Proto: added `prefix: bool` to `WatchRequest`; added `revision: uint64` to `WatchResponse`

- **Unified RocksDB option** (#295): opt-in via `storage.unified_db = true`.
  Uses a single RocksDB instance with 4 column families instead of two separate instances.
  - Reduces memory RSS and file descriptor usage
  - **Experimental**: both paths are supported in v0.2.4; a future release will standardize on one
  - When enabled: data path changes to `db_root_dir/db/` (existing `storage/` data not migrated automatically)

- **Simplified startup API** (#303): Pass a data directory directly — no config file required for common cases
  - `EmbeddedEngine::start(data_dir)` replaces the config-file-only constructor
  - `StandaloneEngine::run(data_dir, shutdown_rx)` for standalone deployments
  - Config file path still accepted via existing constructors; new API uses sensible defaults

### Important Fixes

- **fix(crash-safety) #329**: Leader now commits against durable index, not in-memory index
  - Previously, entries could be marked committed before being flushed to disk, risking data loss on leader crash
  - All acknowledged writes are now guaranteed durable before commit advances

- **fix(raft) #340**: Candidate correctly steps down on same-term AppendEntries with log conflict
  - Eliminates election churn when recovering or newly-joined nodes have lagged logs
  - Aligns with Raft §5.2 (term check takes priority over log matching)

- **fix(snapshot) #315**: Snapshot disk I/O isolated from Inbound event loop via `spawn_blocking`
  - Previously, snapshot transfer competed with consensus and caused `ProposeFailed` (4006) under load

- **fix(snapshot) #308**: Snapshot install success is now driven by the follower's apply confirmation, not the transfer ACK
  - Prevents leader from advancing `match_index` before the follower has actually applied the snapshot

- **fix(snapshot) #253**: Snapshot stale-file corruption on retry eliminated; configurable chunk transfer timeout added

- **fix(snapshot) #290**: Snapshot cooldown reduced from 1 hour to a practical default; adaptive throttling added
  - WAL log compaction now triggers reliably in long-running deployments

- **fix(watch) #294**: Watch buffer overflow now sends a `CANCELED` sentinel instead of silently dropping events
  - Per-watcher channel capacity is `watcher_buffer_size + 1`; the +1 slot is reserved exclusively for the CANCELED event
  - Clients receive `event_type = CANCELED` with `error = WATCH_BUFFER_OVERFLOW (5001)` and must re-sync via Read API then re-register
  - `TrySendError::Closed` (receiver dropped) is now handled separately — silent cleanup, no CANCELED sent
  - Proto: added `WATCH_EVENT_TYPE_CANCELED = 2` and `ErrorCode::WATCH_BUFFER_OVERFLOW = 5001`

- **fix(read) #381**: Linearizable reads in multi-voter clusters now require quorum before serving. Previously a partitioned leader could serve stale reads.

- **fix(cas) #371**: CAS operations in the same `apply_chunk` no longer read stale values
  - Root cause: batch apply used a plain `ReadOptions` snapshot taken before the batch started; concurrent CAS ops targeting the same key within one chunk would overwrite each other
  - Fixed with `WriteBatchWithIndex` — each CAS op in a batch reads its own preceding writes

- **fix(client) #323**: `ClientApi` trait is now correctly exposed in embedded mode without the `client` feature flag

### Changed

- **`StateMachine::apply_chunk` signature** (#388): parameter changed from `Vec<Entry>` to `&[ApplyEntry]`. Custom state machine implementors must update their `impl`. `ApplyEntry` carries the decoded key/value/TTL directly — no proto parsing needed.

- No runtime behavior change for existing deployments — `unified_db` defaults to `false`

- **Zombie detection no longer auto-removes unreachable nodes** (#365):
  Previously, a node that failed to connect N times was automatically removed
  via `BatchRemove`. This was too aggressive and could evict temporarily
  restarting nodes. Detection now emits a `warn` log only — removal remains
  a deliberate operator or upper-layer decision.

### Breaking Change — Snapshot Format

The internal snapshot format changed from RocksDB **checkpoint** (v0.2.3) to
**CF export** (v0.2.4). Existing v0.2.3 snapshots cannot be loaded by v0.2.4.

**Migration**: Before upgrading, delete the `snapshot/` directory under `db_root_dir`.
d-engine will replay from WAL on first start and auto-create a new snapshot once
the log size threshold is reached.

> Note: d-engine does not currently provide a manual snapshot trigger API.
> Snapshots are created automatically based on the configure: e.g. `log_size_threshold`.

### Operational Notes

- **Minimum recommended CPU: 2 cores per node.**
  Each node runs a dedicated WAL IO thread (`buffered_raft_log`) plus tokio async workers
  (defaults to `num_cpus`). On single-core machines all threads share one CPU and latency
  degrades significantly under write load.

### Migration Note — WAL Purge After Snapshot

v0.2.4 purges WAL files after each successful snapshot. If you upgrade from v0.2.3 and
the node starts replaying from WAL before a new snapshot is taken, ensure sufficient
disk space is available for WAL replay. Nodes that have fallen significantly behind may
trigger a snapshot install from the leader instead of WAL replay.

---

## [v0.2.3] - 2026-02-21

### Added

- **CompareAndSwap (CAS) Operation** (#258): Atomic compare-and-swap primitive for distributed coordination
  - Use cases: Distributed locks, leader election, optimistic updates
  - API: `client.compare_and_swap(key, expected_value, new_value)`
  - Performance: No additional protocol round-trips; latency is comparable to regular writes in most workloads
- **Client: `Client::refresh()`** (#278): Rediscover cluster and rebuild connections after leader failover;
  blocks until a noop-committed leader is found or `cluster_ready_timeout` elapses
- **Client: `ClientBuilder::cluster_ready_timeout()`** / **`ClientConfig::cluster_ready_timeout`** (#278):
  Controls how long `build()` / `refresh()` waits for leader readiness (default: 5s)

### Changed

- **Breaking: Protobuf Enum Value Shifts** (#279): All protobuf enums now follow buf lint standards with `UNSPECIFIED = 0`
  - **NodeRole**: Old (Follower=0, Candidate=1, Leader=2, Learner=3) → New (UNSPECIFIED=0, Follower=1, Candidate=2, Leader=3, Learner=4)
  - **NodeStatus**: Old (Promotable=0, ReadOnly=1, Active=2) → New (UNSPECIFIED=0, Promotable=1, ReadOnly=2, Active=3)
  - **ErrorCode**: Old (None=0, NotLeader=1, ...) → New (UNSPECIFIED=0, NotLeader=1, ...)
  - All enum values now have proper prefixes (`NODE_ROLE_*`, `NODE_STATUS_*`, `ERROR_CODE_*`)
  - All fields now use snake_case naming (`leader_id`, `prev_log_index`, etc.)
  - **Breaking: Wire protocol incompatibility**: v0.2.3 cannot communicate with v0.2.2 or earlier
  - **Migration Required**: Update all TOML config files, upgrade all cluster nodes simultaneously (no rolling upgrade), upgrade client SDKs to v0.2.3

- **Unified Client API** (#258): Merged KV and cluster operations into single `ClientApi` trait
  - **Breaking**: `KvClient` → `ClientApi`, `KvError` → `ClientApiError`
  - Simplifies developer experience (single trait for all operations)
  - Both `GrpcClient` and `EmbeddedClient` implement unified interface

- **WriteResult Message** (#258): Replaced `bool succeeded` with `WriteResult` message
  - Improves API extensibility (reserved fields for version tracking)
  - Better type safety for future features

- **Simplified Error Handling** (#258): Removed `LocalClientError`, use `ClientApiError` directly
  - Unified error type across embedded and standalone clients
  - Less boilerplate (no intermediate error type conversion)
  - Clearer error semantics for users

- **Drain-based batch architecture** (#266): Replaced timeout-driven batching with drain-on-arrival pattern
  - Low load: near-zero wait (eliminated ~1ms timeout penalty)
  - High load: natural batching, significant throughput improvement
  - Embedded: linearizable read +92%, lease/eventual read +62% vs v0.2.2
  - See [bench report v0.2.3](benches/reports/v0.2.3/bench_report_v0.2.3.md)

- **Default PersistenceStrategy changed: `MemFirst` → `DiskFirst`** (#268): Raft protocol compliance
  - **Breaking**: Add `persistence_strategy = "MemFirst"` to `[raft.persistence]` config to restore prior behavior

### Fixed

- **Eliminated TOCTOU race in connection pool** (#278): Leader probe and TCP connect now share
  one retry loop under `cluster_ready_timeout`; a leader crash between probe success and connect
  no longer causes a silent failure — it is transparently retried

### Migration Notes

#### Protobuf Breaking Changes

- **Breaking: Wire protocol incompatible with v0.2.2**: All cluster nodes must upgrade simultaneously
- Update configuration files: Change `role` and `status` enum values (e.g., `role = 0` → `role = 1` for Follower)
- Upgrade all client SDKs to v0.2.3 before connecting to upgraded cluster
- See [MIGRATION_GUIDE.md](./MIGRATION_GUIDE.md#-for-v022-users-protobuf-enum-breaking-changes-in-v023) for detailed migration steps

#### API Changes

- Replace `KvClient` with `ClientApi` in trait bounds
- Replace `KvError` with `ClientApiError` in error handling
- Update imports: `use d_engine::client::ClientApi;`

---

## [v0.2.2] - 2026-01-12

### Key Improvements

- **ReadIndex Batching** - 440% linearizable read performance improvement (#236)
- **Embedded Mode Benchmarks** - Zero-copy performance validated (#233)
- **Cluster State APIs** - HA support (#234)
  - New: `is_leader()`, `node_id()`, `current_term()`, `wait_ready()`
  - Use case: Load balancers, health checks, leader discovery

---

### Critical Fixes

- **Inconsistent Reads** (#228): Single-node mode returning stale data
- **Learner Promotion** (#212): Promotion stuck due to voter count bugs
- **Data Loss** (#242): Storage layer durability bugs
- **Snapshot Purge** (#235): Single-node cluster NoPeersAvailable error
- **Startup Race** (#209): `wait_ready()` timeout race condition

---

### Breaking Changes

**None** - All changes are backward compatible

---

## [v0.2.1] - 2026-01-01

### Highlights for Developers

#### Workspace Structure - Modular Dependencies

**Problem**: v0.1.x pulled all dependencies even for client-only usage  
**Solution**: Feature flags `client`/`server`/`full` - depend only on what you need

```toml
# Client-only (lightweight)
d-engine = { version = "0.2", features = ["client"] }

# Embedded server (full engine)
d-engine = { version = "0.2", features = ["server"] }
```

**Impact**: Faster builds, smaller binaries

#### TTL/Lease - Automatic Key Expiration

**Use Case**: Distributed locks, session management, temporary state  
**API**: `client.put_with_ttl("session:123", data, Duration::from_secs(60))`  
**Feature**: Crash-safe (survives restart via absolute expiration time)

#### Watch API - Real-Time Key Monitoring

**Use Case**: Config change notifications, service discovery  
**Example**:

```rust,ignore
let mut watcher = client.watch("config/").await?;
while let Some(event) = watcher.next().await {
    println!("Changed: {:?}", event);
}
```

**Performance**: Lock-free, <0.1ms notification latency

#### StandaloneEngine - One-Line Deployment

**Use Case**: Independent server process (production deployment)  
**API**: `run(shutdown_rx)` uses env config, `run_with(config_path, shutdown_rx)` uses explicit config  
**Benefit**: Blocks until shutdown, no manual lifecycle management

#### EmbeddedEngine - In-Process Integration

**Use Case**: Embed d-engine in your Rust application  
**API**: `start()` uses env config, `start_with(config_path)` uses explicit config, `start_custom(...)` for advanced usage  
**Benefit**: Zero gRPC overhead via EmbeddedClient (<0.1ms latency)

#### EmbeddedClient - Zero-Overhead Embedded Access

**When**: Your app and d-engine in same process  
**Benefit**: Skip gRPC serialization, direct memory access (<0.1ms)  
**Example**: See `examples/service-discovery-embedded/`

---

### New Examples

- `examples/quick-start/` - 5-minute single-node setup
- `examples/single-node-expansion/` - Dynamic 1→3 node scaling
- `examples/service-discovery-embedded/` - EmbeddedClient zero-overhead access
- `examples/service-discovery-standalone/` - Watch API pattern

---

### Breaking Changes

**File-based State Machine WAL Format**

- WAL now uses absolute expiration time (not relative TTL)
- **Action Required**: See [MIGRATION_GUIDE.md](./MIGRATION_GUIDE.md) if upgrading from v0.1.x
- **New users**: No action needed

---

### Performance & Quality

- Watch API: Lock-free, tested with 1000+ concurrent watchers, <0.1ms notification latency
- TTL cleanup: Lazy (read-time check) + Background (scheduled task), <1% CPU overhead
- 1000+ new integration tests covering edge cases
- Zero clippy warnings across entire codebase

---

## [v0.1.4] - 2025-10-12

### Features

- **Read Consistency Policies**: Implemented three-tier read consistency model with LeaseRead, LinearizableRead, and EventualConsistency support (#142)
- **Lease-Based Read Optimization**: Added leader-local reads with lease validation for improved read performance without sacrificing strong consistency (#142)

### Performance

- **Write Path Optimization**: Optimized RocksDB write path and Raft log loop for reduced latency (#141)
- **Zero-Copy Proto**: Migrated proto bytes fields to `bytes::Bytes` for zero-copy serialization (#140)
- **gRPC Compression**: Refactored gRPC compression configuration for Raft transport layer (#143)
- **Long-lived Peer Connections**: Optimized AppendEntries network layer with persistent peer task pools (#138)
- **Dedicated Read Thread Pool**: Offloaded state machine read operations to separate thread pool to improve throughput (#135)

### Testing

- **Multi-node Deployment**: Conducted comprehensive multi-node deployment testing for throughput validation (#137)
- **100K QPS Benchmark**: Achieved sustained 100,000+ QPS in high concurrency scenarios

---

## [v0.1.3] - 2025-09-01

### Features

- **Learner Join Flow**: Revised learner join process with promotion/fail semantics (#101)
- **Node Removal**: Automatic Node Removal (#102)
- **Learner Discovery**: Added auto-discovery support for new learner nodes (#89)
- **Snapshot Feature**: Implemented snapshot feature (#79)
- **Snapshot Compression**: Refactored compression logic from StateMachine to StateMachineHandler (#122)
- **Log Conflict Resolution**: Implemented first/last index for term to resolve replication conflicts (#45)
- **RocksDB Feature Flag**: Made RocksDB adapter optional via feature flag (#125)
- **Peer Connection Cache**: Enable RPC connection cache (#109)

### Fixes

- **Leaership Confirmation** Retry leadership noop confirmation until timeout (#106)

### Refactors

- **StateMachine API**: Made StateMachine trait more developer-friendly (#120)
- **StorageEngine API**: Made StorageEngine trait more developer-friendly (#119)

---

## [v0.1.2] - 2025-04-20

### Features

- **Benchmarking**: Added etcd v3.5 benchmarking on Mac Mini M2 (#59)
- **Client Example**: Created new crate client usage example (#71)
- **Raft Protocol**: Leader now sends empty log entry after election (#43)

### Fixes

- **Logging**: Replaced `log` crate with `tracing` implementation (#68)
- **Node Shutdown**: Fixed unexpected node termination after stress tests (#70)

### Refactors

- **Error Handling**: Separated protocol errors from system-level errors (#66)

---

## [v0.1.0] - 2025-04-11

### Added

- Initial implementation of core Raft consensus algorithm
  - Leader election
  - Log replication
  - State machine persistence
- Basic cluster communication layer using gRPC
  - Node-to-node heartbeat mechanism
  - AppendEntries RPC implementation
- Minimal working example demonstrating 3-node cluster setup

---

[//]: # "Version Links"
[v0.1.0]: https://github.com/deventlab/d-engine/releases/tag/v0.1.0
[v0.1.2]: https://github.com/deventlab/d-engine/releases/tag/v0.1.2
[v0.1.3]: https://github.com/deventlab/d-engine/releases/tag/v0.1.3
