use d_engine_core::storage_engine_test::EntryAt;
use d_engine_proto::common::NodeRole;
use d_engine_proto::common::NodeStatus;
use d_engine_proto::server::cluster::NodeMeta;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use d_engine_core::Error;
use d_engine_core::MockStateMachine;
use d_engine_core::MockStorageEngine;
use d_engine_core::RaftLogCore;
use d_engine_core::RaftNodeConfig;
use d_engine_core::StateMachine;
use d_engine_core::StorageEngine;
use serial_test::serial;
use tempfile::TempDir;
use tempfile::tempdir;
use tokio::sync::watch;
use tracing_test::traced_test;

use crate::FileStateMachine;
use crate::FileStorageEngine;
use crate::network::grpc::grpc_transport::GrpcTransport;
use crate::node::DataDirLock;
use crate::node::NodeBuilder;
use crate::node::RaftTypeConfig;
use crate::test_utils::insert_raft_log;
use crate::test_utils::insert_state_machine;

/// These components should not be initialized during builder setup; developers should have the
/// highest priority to customize them first.
#[test]
fn test_new_initializes_default_components_with_none() {
    let (_, shutdown_rx) = watch::channel(());
    let builder = NodeBuilder::<MockStorageEngine, MockStateMachine>::new_from_db_path(
        "/tmp/test_new_initializes_default_components",
        shutdown_rx,
    );

    assert!(builder.storage_engine.is_none());
    assert!(builder.state_machine.is_none());
    assert!(builder.transport.is_none());
    assert!(builder.membership.is_none());
    assert!(builder.state_machine_handler.is_none());
    assert!(builder.snapshot_policy.is_none());
    assert!(builder.node.is_none());
}

#[tokio::test]
#[traced_test]
async fn test_set_raft_log_replaces_default() {
    // Prepare RaftTypeConfig components
    let temp_dir = TempDir::new().expect("Failed to create temp directory");
    let id = 1;

    let mock_storage_engine =
        Arc::new(FileStorageEngine::new(temp_dir.path().join("storage_engine")).unwrap());

    let buffered_raft_log =
        RaftLogCore::<RaftTypeConfig<FileStorageEngine, FileStateMachine>>::new(
            id,
            mock_storage_engine.clone(),
            None,
            5000,
        )
        .expect("RaftLogCore::new");

    // diff customization raft_log with orgional one
    let expected_raft_log_ids = vec![1, 2];
    insert_raft_log(&buffered_raft_log, expected_raft_log_ids.clone(), 1).await;

    let mock_state_machine =
        FileStateMachine::new(temp_dir.path().join("state_machine")).await.unwrap();

    let expected_state_machine_ids = vec![1, 2, 3];
    insert_state_machine(&mock_state_machine, expected_state_machine_ids.clone(), 1).await;

    let (_, shutdown_rx) = watch::channel(());
    let builder = NodeBuilder::<FileStorageEngine, FileStateMachine>::new_from_db_path(
        temp_dir.path().join("db_path").to_str().unwrap(),
        shutdown_rx,
    )
    .storage_engine(mock_storage_engine)
    .state_machine(mock_state_machine);

    // Verify that raft_log is replaced with customization one
    assert_eq!(
        builder.storage_engine.as_ref().unwrap().last_index(),
        expected_raft_log_ids[1]
    );
    // Verify the builder kept the customized state machine: every pre-inserted entry is readable
    let state_machine = builder.state_machine.as_ref().unwrap();
    for id in &expected_state_machine_ids {
        let key = id.to_be_bytes();
        assert_eq!(
            state_machine.get(&key).unwrap(),
            Some(bytes::Bytes::from(key.to_vec())),
            "pre-inserted entry {id} missing from the builder's state machine"
        );
    }
}

#[tokio::test]
#[traced_test]
async fn test_build_creates_node() {
    let (_, shutdown_rx) = watch::channel(());
    let temp_dir = tempdir().unwrap();

    // Use FileStateMachine instead of MockStateMachine to properly test try_inject_lease
    // MockStateMachine has issues with mockall not generating proper expectations for &mut self
    // methods
    let file_sm = FileStateMachine::new(temp_dir.path().join("sm")).await.expect("create file sm");

    let builder = NodeBuilder::<MockStorageEngine, FileStateMachine>::new_from_db_path(
        temp_dir.path().to_str().unwrap(),
        shutdown_rx,
    )
    .state_machine(file_sm)
    .storage_engine(Arc::new(MockStorageEngine::with_id(
        "builder_test_build_creates_node".into(),
    )));
    let builder = with_grpc_transport(builder).build().await.expect("build should succeed");

    // Verify that the node instance is generated
    assert!(builder.node.is_some());
}

/// Builds node 1 with the given role in `initial_cluster` and returns the role it starts in.
async fn start_role_for(
    role: NodeRole,
    case: &str,
) -> i32 {
    let (_, shutdown_rx) = watch::channel(());
    let temp_dir = tempdir().unwrap();
    let file_sm = FileStateMachine::new(temp_dir.path().join("sm")).await.expect("create file sm");
    let mut builder = NodeBuilder::<MockStorageEngine, FileStateMachine>::new_from_db_path(
        temp_dir.path().to_str().unwrap(),
        shutdown_rx,
    )
    .state_machine(file_sm)
    .storage_engine(Arc::new(MockStorageEngine::with_id(format!(
        "builder_test_start_role_{case}"
    ))));
    builder.node_config.cluster.initial_cluster = vec![NodeMeta {
        id: 1,
        address: "127.0.0.1:9081".to_string(),
        role: role as i32,
        status: NodeStatus::Promotable as i32,
    }];
    let builder = with_grpc_transport(builder).build().await.expect("build should succeed");
    let node = builder.node.expect("build must produce a node");
    node.raft_core.lock().await.role.as_i32()
}

/// A node listed as a learner in `initial_cluster` joins without a vote. It must start as
/// Learner: started as Follower, it would run elections and vote before the cluster has
/// promoted it. A node listed as a voter starts as Follower.
#[tokio::test]
async fn test_build_starts_a_learner_as_learner_and_a_voter_as_follower() {
    assert_eq!(
        start_role_for(NodeRole::Learner, "learner").await,
        NodeRole::Learner as i32,
        "a node configured as a learner must start as Learner"
    );
    assert_eq!(
        start_role_for(NodeRole::Follower, "voter").await,
        NodeRole::Follower as i32,
        "a node configured as a voter must start as Follower"
    );
}

/// A node that stopped between installing a snapshot and purging its log restarts with the state
/// machine at the snapshot boundary (9, 4) and a log that still holds entries 1..=9 from term 2,
/// a history the cluster dropped. `build()` must repair the log before the node starts: the
/// first conflicting entry from the leader would otherwise be refused as a rewrite of committed
/// history, and the node would stop on every restart.
#[tokio::test]
#[traced_test]
async fn test_build_purges_a_raft_log_that_disagrees_with_the_state_machine() {
    let temp_dir = tempdir().unwrap();
    let storage_engine =
        Arc::new(FileStorageEngine::new(temp_dir.path().join("storage_engine")).unwrap());

    let raft_log = RaftLogCore::<RaftTypeConfig<FileStorageEngine, FileStateMachine>>::new(
        1,
        storage_engine.clone(),
        None,
        5000,
    )
    .expect("RaftLogCore::new");
    insert_raft_log(&raft_log, (1..=9).collect(), 2).await;
    let file_sm = FileStateMachine::new(temp_dir.path().join("state_machine")).await.unwrap();
    insert_state_machine(&file_sm, (1..=9).collect(), 4).await;

    assert!(
        storage_engine.entry_at(9).unwrap().is_some(),
        "the log must hold the stale entry before the node is built"
    );

    let (_shutdown_tx, shutdown_rx) = watch::channel(());
    let builder = NodeBuilder::<FileStorageEngine, FileStateMachine>::new_from_db_path(
        temp_dir.path().join("db_path").to_str().unwrap(),
        shutdown_rx,
    )
    .state_machine(file_sm)
    .storage_engine(storage_engine.clone());
    with_grpc_transport(builder).build().await.expect("build should succeed");

    for index in 1..=9 {
        assert!(
            storage_engine.entry_at(index).unwrap().is_none(),
            "entry {index} of the dropped history must be purged by build()"
        );
    }
}

#[tokio::test]
async fn test_start_fails_without_components() {
    let (_, shutdown_rx) = watch::channel(());
    let builder = NodeBuilder::<MockStorageEngine, MockStateMachine>::new_from_db_path(
        "/tmp/test_start_fails_without_components",
        shutdown_rx,
    );

    // start() should fail if storage_engine or state_machine not set
    let result = builder.start().await;
    assert!(result.is_err());
}

/// A node whose RPC port is already taken must fail to start, not start without its RPC server.
///
/// Scenario: a node restarts while another process holds its listen port. If `start()` still
/// returned `Ok`, the node would run without an RPC server: the leader could never reach it, so it
/// would never catch up, while its owner believes it is a healthy cluster member.
#[tokio::test]
async fn test_start_fails_when_listen_address_is_taken() {
    let (_shutdown_tx, shutdown_rx) = watch::channel(());
    let temp_dir = tempdir().unwrap();

    let taken = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let mut config = RaftNodeConfig::new().unwrap().validate().unwrap();
    config.cluster.listen_address = taken.local_addr().unwrap();

    let file_sm = FileStateMachine::new(temp_dir.path().join("sm")).await.expect("create file sm");
    let result = NodeBuilder::<MockStorageEngine, FileStateMachine>::from_node_config(
        temp_dir.path().to_str().unwrap(),
        config,
        shutdown_rx,
    )
    .state_machine(file_sm)
    .storage_engine(Arc::new(MockStorageEngine::with_id(
        "builder_test_start_fails_when_listen_address_is_taken".into(),
    )))
    .start()
    .await;

    assert!(
        result.is_err(),
        "start() must fail when the RPC listen address is already in use"
    );
}

// Test helper function: create a temporary configuration file
fn create_temp_config(content: &str) -> (PathBuf, String) {
    let dir = tempdir().unwrap();
    let file_path = dir.path().join("test_config.toml");
    std::fs::write(&file_path, content).unwrap();
    (dir.keep(), file_path.to_str().unwrap().to_string())
}

#[test]
fn test_config_override_invalid_path() {
    let base_config = RaftNodeConfig::new().unwrap();
    let base_config = base_config.validate().unwrap();
    let result = base_config.with_override_config("non_existent.toml");

    assert!(
        matches!(result, Err(Error::Config(_))),
        "Should return ConfigError for invalid path"
    );
}

#[test]
#[serial]
fn test_config_override_invalid_format() {
    let (_dir, config_path) = create_temp_config(
        r#"
    invalid_toml_format
    cluster: {
    data_dir: "./custom_db"
    }
    "#,
    );

    let base_config = RaftNodeConfig::new().unwrap();
    let base_config = base_config.validate().unwrap();
    let result = base_config.with_override_config(&config_path);

    assert!(
        matches!(result, Err(Error::Config(_))),
        "Should return ConfigError for invalid format"
    );
}

#[test]
#[serial]
fn test_config_override_priority() {
    // default listen_address = 127.0.0.1:9081 < file override (:9082) < env override (:9083).
    // Uses listen_address rather than node_id: overriding node_id alone would fail the
    // separate self-in-cluster validate() check against the default initial_cluster (id=1).
    let (_dir, config_path) = create_temp_config(
        r#"
    [cluster]
    listen_address = "127.0.0.1:9082"
    "#,
    );

    temp_env::with_vars(
        vec![
            ("CONFIG_PATH", Some(config_path.as_str())),
            ("RAFT__CLUSTER__LISTEN_ADDRESS", Some("127.0.0.1:9083")),
        ],
        || {
            let config = RaftNodeConfig::new().unwrap().validate().unwrap();

            // Verify that environment variables have higher priority than configuration
            // files
            assert_eq!(
                config.cluster.listen_address,
                "127.0.0.1:9083".parse::<std::net::SocketAddr>().unwrap(),
                "Environment variable should override file config"
            );
        },
    );
}

#[test]
#[serial]
fn test_partial_override() {
    let (_dir, config_path) = create_temp_config(
        r#"
    [raft.election]
    election_timeout_min = 500
    "#,
    );

    let base_config = RaftNodeConfig::new().unwrap();
    let base_config = base_config.validate().unwrap();
    let updated_config = base_config.with_override_config(&config_path).unwrap();

    // Validate covered fields
    assert_eq!(
        updated_config.raft.election.election_timeout_min, 500,
        "Raft config should be overridden"
    );

    // Verify unmodified fields
    assert_eq!(
        updated_config.cluster.node_id, base_config.cluster.node_id,
        "Cluster config should remain unchanged"
    );
}

#[test]
fn test_from_node_config_preserves_caller_config() {
    let (_, shutdown_rx) = watch::channel(());
    let config = RaftNodeConfig::new().unwrap();
    let mut config = config.validate().unwrap();
    config.cluster.node_id = 99;

    let builder = NodeBuilder::<MockStorageEngine, MockStateMachine>::from_node_config(
        "test-data",
        config,
        shutdown_rx,
    );

    // Verify caller's config is used directly — no detour through RaftNodeConfig::new() defaults
    assert_eq!(
        builder.node_config.cluster.node_id, 99,
        "from_node_config must use caller's config without going through RaftNodeConfig::new()"
    );
}

#[test]
#[serial]
fn test_node_config_setter_syncs_node_id() {
    let (_, shutdown_rx) = watch::channel(());
    let config = RaftNodeConfig::new().unwrap();
    let mut config = config.validate().unwrap();
    config.cluster.node_id = 7;

    let builder =
        NodeBuilder::<MockStorageEngine, MockStateMachine>::new("test-data", None, shutdown_rx)
            .node_config(config);

    // node_config on the builder must reflect the new config after setter
    assert_eq!(
        builder.node_config.cluster.node_id, 7,
        "node_config() setter must sync node_id into both node_config and internal node_id field"
    );
}

/// `build()` needs a transport; production gets the gRPC one from `start()`.
fn with_grpc_transport<SE, SM>(builder: NodeBuilder<SE, SM>) -> NodeBuilder<SE, SM>
where
    SE: StorageEngine + std::fmt::Debug,
    SM: StateMachine + std::fmt::Debug,
{
    let transport = GrpcTransport::new(builder.node_id, builder.node_config.clone());
    builder.transport(transport)
}

/// `build()` works with any transport, so it cannot pick one: a builder without a transport
/// must fail instead of silently falling back to gRPC.
#[tokio::test]
async fn test_build_without_a_transport_fails() {
    let (_shutdown_tx, shutdown_rx) = watch::channel(());
    let temp_dir = tempdir().unwrap();
    let file_sm = FileStateMachine::new(temp_dir.path().join("sm")).await.expect("create file sm");

    let result = NodeBuilder::<MockStorageEngine, FileStateMachine>::new_from_db_path(
        temp_dir.path().to_str().unwrap(),
        shutdown_rx,
    )
    .state_machine(file_sm)
    .storage_engine(Arc::new(MockStorageEngine::with_id(
        "builder_test_build_without_a_transport_fails".into(),
    )))
    .build()
    .await;

    assert!(
        matches!(
            result,
            Err(Error::System(d_engine_core::SystemError::NodeStartFailed(ref msg))) if msg.contains("transport")
        ),
        "expected NodeStartFailed about the missing transport"
    );
}

// ---------------------------------------------------------------------------------------------
// Startup when the log was purged past the newest snapshot (#528).
//
// A follower applies committed entries before its own copy of the log is synced. If the state
// machine reaches disk and the log does not, a power loss leaves the state machine ahead of the
// log. At startup the log is then purged up to the state machine's applied entry, and those
// entries exist on this node only inside the state machine. When this node leads, a follower
// that needs them can only be sent a snapshot, so a snapshot must cover everything the log
// purged. Without one the leader keeps sending its older snapshot, the follower keeps ignoring
// it, and the cluster stops serving.
// ---------------------------------------------------------------------------------------------

/// The node's database directory and the snapshot directory inside it.
fn db_path(temp_dir: &TempDir) -> PathBuf {
    temp_dir.path().join("db_path")
}

fn snapshots_dir(temp_dir: &TempDir) -> PathBuf {
    db_path(temp_dir).join("snapshots")
}

/// The file names in the snapshot directory, sorted; empty when the directory does not exist.
fn snapshot_files(temp_dir: &TempDir) -> Vec<String> {
    let Ok(entries) = std::fs::read_dir(snapshots_dir(temp_dir)) else {
        return Vec::new();
    };
    let mut names: Vec<String> = entries
        .flatten()
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    names
}

/// A recorded snapshot at (index, term): its archive and its record are both on disk.
fn assert_recorded_snapshot(
    temp_dir: &TempDir,
    index: u64,
    term: u64,
    why: &str,
) {
    let dir = snapshots_dir(temp_dir);
    let archive = dir.join(format!("snapshot-{index}-{term}.tar.gz"));
    let record = dir.join(format!("snapshot-{index}-{term}.meta"));
    let files = snapshot_files(temp_dir);
    assert!(
        record.is_file(),
        "{why}: no record for a snapshot at ({index}, {term}); snapshot dir holds {files:?}"
    );
    assert!(
        std::fs::metadata(&archive).map(|m| m.len() > 0).unwrap_or(false),
        "{why}: the recorded snapshot at ({index}, {term}) has no archive; snapshot dir holds {files:?}"
    );
}

/// A log of `log_len` entries in term 4 and a state machine that applied entries 1..=9 in term
/// 4, both on disk in `temp_dir`.
async fn log_and_state_machine(
    temp_dir: &TempDir,
    log_len: u64,
) -> (
    Arc<FileStorageEngine>,
    Arc<RaftLogCore<RaftTypeConfig<FileStorageEngine, FileStateMachine>>>,
    FileStateMachine,
) {
    let storage_engine =
        Arc::new(FileStorageEngine::new(temp_dir.path().join("storage_engine")).unwrap());
    let raft_log = RaftLogCore::<RaftTypeConfig<FileStorageEngine, FileStateMachine>>::new(
        1,
        storage_engine.clone(),
        None,
        5000,
    )
    .expect("RaftLogCore::new");
    if log_len > 0 {
        insert_raft_log(&raft_log, (1..=log_len).collect(), 4).await;
    }
    let file_sm = FileStateMachine::new(temp_dir.path().join("state_machine")).await.unwrap();
    insert_state_machine(&file_sm, (1..=9).collect(), 4).await;
    (storage_engine, raft_log, file_sm)
}

async fn build_node(
    temp_dir: &TempDir,
    storage_engine: Arc<FileStorageEngine>,
    file_sm: FileStateMachine,
) -> crate::Result<NodeBuilder<FileStorageEngine, FileStateMachine>> {
    let (_shutdown_tx, shutdown_rx) = watch::channel(());
    let builder = NodeBuilder::<FileStorageEngine, FileStateMachine>::new_from_db_path(
        db_path(temp_dir).to_str().unwrap(),
        shutdown_rx,
    )
    .state_machine(file_sm)
    .storage_engine(storage_engine);
    with_grpc_transport(builder).build().await
}

/// The state machine applied entries 1..=9, the log reached disk only up to 5, and there is no
/// snapshot. Startup purges the log up to 9, so entries 6..=9 exist only in the state machine:
/// startup must leave a recorded snapshot at (9, 4) that covers them.
#[tokio::test]
#[traced_test]
async fn test_build_leaves_a_snapshot_covering_a_log_purged_past_the_newest_snapshot() {
    let temp_dir = tempdir().unwrap();
    let (storage_engine, _raft_log, file_sm) = log_and_state_machine(&temp_dir, 5).await;

    build_node(&temp_dir, storage_engine.clone(), file_sm)
        .await
        .expect("build should succeed");

    for index in 1..=5 {
        assert!(
            storage_engine.entry_at(index).unwrap().is_none(),
            "entry {index} must be purged: the state machine is at 9"
        );
    }
    assert_recorded_snapshot(&temp_dir, 9, 4, "entries 6..=9 were purged from the log");
}

/// The first restart purged the log up to 9 and lost power again before it made a snapshot.
/// On the next restart the log and the state machine already agree, so nothing is purged, but
/// entries up to 9 are still covered by no snapshot: startup must make one now.
#[tokio::test]
#[traced_test]
async fn test_build_makes_the_missing_snapshot_after_power_loss_between_purge_and_snapshot() {
    let temp_dir = tempdir().unwrap();
    let (storage_engine, raft_log, file_sm) = log_and_state_machine(&temp_dir, 5).await;
    // The first restart's purge, then the power loss: no snapshot was made.
    raft_log
        .align_with_state_machine(file_sm.last_applied())
        .await
        .expect("first restart purges the log up to 9");
    drop(raft_log);
    assert!(
        snapshot_files(&temp_dir).iter().all(|f| !f.ends_with(".meta")),
        "the first restart must have left no snapshot"
    );

    build_node(&temp_dir, storage_engine, file_sm)
        .await
        .expect("build should succeed");

    assert_recorded_snapshot(
        &temp_dir,
        9,
        4,
        "the log was purged up to 9 on the restart before",
    );
}

/// The first restart purged the log up to 9 and recorded a snapshot at (9, 4), then lost power
/// before the node was running. The next restart finds everything covered: it must keep that
/// snapshot and not make it again, or every restart would pay for one.
#[tokio::test]
#[traced_test]
async fn test_build_keeps_the_snapshot_after_power_loss_right_after_it_was_recorded() {
    let temp_dir = tempdir().unwrap();
    let (storage_engine, _raft_log, file_sm) = log_and_state_machine(&temp_dir, 5).await;
    drop(
        build_node(&temp_dir, storage_engine.clone(), file_sm)
            .await
            .expect("first restart should succeed"),
    );
    assert_recorded_snapshot(&temp_dir, 9, 4, "the first restart must make the snapshot");
    // A snapshot made again would replace this content.
    let archive = snapshots_dir(&temp_dir).join("snapshot-9-4.tar.gz");
    std::fs::write(&archive, b"made by the first restart").unwrap();

    let file_sm = FileStateMachine::new(temp_dir.path().join("state_machine")).await.unwrap();
    assert_eq!(
        file_sm.last_applied().index,
        9,
        "the state machine kept its data"
    );
    build_node(&temp_dir, storage_engine, file_sm)
        .await
        .expect("second restart should succeed");

    assert_eq!(
        std::fs::read(&archive).unwrap(),
        b"made by the first restart",
        "the snapshot already covers the purged entries and must not be made again"
    );
}

/// A power loss while the snapshot was being written left an archive at (9, 4) with no record.
/// It is not a snapshot: startup must not take it for one, and must end with a recorded,
/// complete snapshot at (9, 4).
#[tokio::test]
#[traced_test]
async fn test_build_does_not_count_an_unrecorded_archive_as_the_covering_snapshot() {
    let temp_dir = tempdir().unwrap();
    let (storage_engine, _raft_log, file_sm) = log_and_state_machine(&temp_dir, 5).await;
    std::fs::create_dir_all(snapshots_dir(&temp_dir)).unwrap();
    std::fs::write(
        snapshots_dir(&temp_dir).join("snapshot-9-4.tar.gz"),
        b"cut short",
    )
    .unwrap();

    build_node(&temp_dir, storage_engine, file_sm)
        .await
        .expect("build should succeed");

    assert_recorded_snapshot(
        &temp_dir,
        9,
        4,
        "the archive left by the power loss had no record",
    );
    let archive = snapshots_dir(&temp_dir).join("snapshot-9-4.tar.gz");
    assert_ne!(
        std::fs::read(&archive).unwrap(),
        b"cut short",
        "the recorded snapshot must not be the archive the power loss cut short"
    );
}

/// The log holds every entry the state machine applied, in the same term: a normal restart.
/// Startup must neither purge the log nor make a snapshot, or every restart would pay for one.
#[tokio::test]
#[traced_test]
async fn test_build_makes_no_snapshot_when_the_log_holds_the_applied_entry() {
    let temp_dir = tempdir().unwrap();
    let (storage_engine, _raft_log, file_sm) = log_and_state_machine(&temp_dir, 12).await;

    build_node(&temp_dir, storage_engine.clone(), file_sm)
        .await
        .expect("build should succeed");

    for index in 1..=12 {
        assert!(
            storage_engine.entry_at(index).unwrap().is_some(),
            "entry {index} must stay: the log agrees with the state machine"
        );
    }
    assert!(
        snapshot_files(&temp_dir).iter().all(|f| !f.ends_with(".meta")),
        "a normal restart must not make a snapshot; snapshot dir holds {:?}",
        snapshot_files(&temp_dir)
    );
}

/// Files a power loss can leave in the snapshot directory: an archive that was never recorded, a
/// record written to its temporary name only, and the parts of a snapshot that was being
/// received. None of them is a snapshot. Startup must remove each one and keep the recorded
/// snapshot. That each removal is logged is checked where the log line is written.
#[tokio::test]
#[traced_test]
async fn test_build_removes_leftover_snapshot_files_and_keeps_the_recorded_snapshot() {
    let temp_dir = tempdir().unwrap();
    let (storage_engine, _raft_log, file_sm) = log_and_state_machine(&temp_dir, 5).await;
    let dir = snapshots_dir(&temp_dir);
    std::fs::create_dir_all(&dir).unwrap();
    let leftovers = [
        "snapshot-3-4.tar.gz",
        "snapshot-3-4.meta.tmp",
        "temp-snapshot.part.tar.gz",
    ];
    for name in leftovers {
        std::fs::write(dir.join(name), b"left by a power loss").unwrap();
    }
    std::fs::create_dir_all(dir.join("temp-snapshot.part_20261226_000000")).unwrap();

    build_node(&temp_dir, storage_engine, file_sm)
        .await
        .expect("build should succeed");

    assert_recorded_snapshot(&temp_dir, 9, 4, "the recorded snapshot must be kept");
    for name in leftovers.iter().copied().chain(["temp-snapshot.part_20261226_000000"]) {
        assert!(
            !dir.join(name).exists(),
            "leftover {name} must be removed at startup"
        );
    }
}

/// The caller cancels `build()` while recovery is changing the snapshot directory, then starts
/// the node again in the same process. Recovery cannot be stopped halfway, so it must keep the
/// data directory locked until it is done: otherwise the second start works in the directory at
/// the same time, and the first one can delete the snapshot the second one just made.
///
/// The runtime has one blocking thread and the test occupies it, so recovery is held at its
/// first file operation for as long as the test needs.
#[test]
fn test_build_cancelled_during_recovery_keeps_data_dir_locked_until_recovery_ends() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    runtime.block_on(async {
        let temp_dir = tempdir().unwrap();
        let (storage_engine, _raft_log, file_sm) = log_and_state_machine(&temp_dir, 5).await;
        let leftover = snapshots_dir(&temp_dir).join("snapshot-9-4.tar.gz");
        std::fs::create_dir_all(snapshots_dir(&temp_dir)).unwrap();
        std::fs::write(&leftover, b"cut short").unwrap();

        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let blocker = tokio::task::spawn_blocking(move || {
            let _ = release_rx.recv();
        });

        // The timeout drops the build() future: that is the cancellation.
        let build = build_node(&temp_dir, storage_engine, file_sm);
        assert!(
            tokio::time::timeout(Duration::from_millis(500), build).await.is_err(),
            "build() must still be in recovery when it is cancelled"
        );
        assert_eq!(
            std::fs::read(&leftover).unwrap(),
            b"cut short",
            "recovery must not have reached the snapshot directory yet"
        );
        assert!(
            DataDirLock::acquire(&db_path(&temp_dir)).is_err(),
            "the data directory was unlocked while recovery still had files to change"
        );

        release_tx.send(()).unwrap();
        blocker.await.unwrap();
        let _lock = tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                if let Ok(lock) = DataDirLock::acquire(&db_path(&temp_dir)) {
                    break lock;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the data directory must be unlocked once recovery ends");

        assert_recorded_snapshot(&temp_dir, 9, 4, "recovery must finish before it unlocks");
        assert_ne!(
            std::fs::read(&leftover).unwrap(),
            b"cut short",
            "the leftover archive must have been replaced by a complete snapshot"
        );
    });
}
