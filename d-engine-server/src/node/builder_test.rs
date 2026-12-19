use d_engine_core::storage_engine_test::EntryAt;
use d_engine_proto::common::NodeRole;
use d_engine_proto::common::NodeStatus;
use d_engine_proto::server::cluster::NodeMeta;
use std::path::PathBuf;
use std::sync::Arc;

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
