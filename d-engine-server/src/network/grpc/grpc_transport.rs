//! Centerialized all RPC client operations will make unit test eaiser.
//! We also want to refactor all the APIs based its similar parttern.

use std::collections::HashSet;
use std::marker::PhantomData;
use std::sync::Arc;

use async_trait::async_trait;
use d_engine_core::BackgroundSnapshotTransfer;
use d_engine_core::BackoffPolicy;
use d_engine_core::ClusterUpdateResult;
use d_engine_core::Error;
use d_engine_core::Membership;
use d_engine_core::MembershipError;
use d_engine_core::NetworkError;
use d_engine_core::RaftNodeConfig;
use d_engine_core::ReplicationStream;
use d_engine_core::Result;
use d_engine_core::RetryPolicies;
use d_engine_core::SnapshotConfig;
use d_engine_core::StateMachineHandler;
use d_engine_core::Transport;
use d_engine_core::TypeConfig;
use d_engine_core::alias::MOF;
use d_engine_core::alias::SMHOF;
use d_engine_core::grpc_task_with_timeout_and_exponential_backoff;
use d_engine_proto::server::cluster::ClusterConfChangeRequest;
use d_engine_proto::server::cluster::JoinResponse;
use d_engine_proto::server::cluster::LeaderDiscoveryRequest;
use d_engine_proto::server::cluster::LeaderDiscoveryResponse;
use d_engine_proto::server::cluster::NodeMeta;
use d_engine_proto::server::cluster::cluster_management_service_client::ClusterManagementServiceClient;
use d_engine_proto::server::election::VoteRequest;
use d_engine_proto::server::election::VoteResponse;
use d_engine_proto::server::election::raft_election_service_client::RaftElectionServiceClient;
use d_engine_proto::server::replication::AppendEntriesRequest;
use d_engine_proto::server::replication::raft_replication_service_client::RaftReplicationServiceClient;
use futures::FutureExt;
use futures::StreamExt;
use futures::stream::FuturesUnordered;
use tokio::sync::mpsc;
use tokio::task;
use tokio_stream::wrappers::ReceiverStream;
use tonic::codec::CompressionEncoding;
use tonic::transport::Channel;
use tracing::debug;
use tracing::error;
use tracing::info;
use tracing::warn;

use crate::network::ConnectionCache;
use crate::network::ConnectionType;
use crate::network::HealthChecker;
use crate::network::HealthCheckerApis;
use crate::network::HealthMonitor;
use crate::network::RaftHealthMonitor;
use crate::utils::async_task::task_with_timeout_and_exponential_backoff;
use crate::utils::cluster::majority_count;
use crate::utils::net::address_str;

/// Sends Raft RPCs to peers over gRPC.
///
/// Owns everything about reaching a peer: the cached connections and the count of
/// failed RPCs per peer that decides when a peer is reported as a zombie.
pub struct GrpcTransport<T>
where
    T: TypeConfig,
{
    pub(crate) my_id: u32,

    config: RaftNodeConfig,

    /// Open connections, reused across RPCs; keyed by peer and connection type.
    pub(crate) connection_cache: ConnectionCache,

    /// Shared with the node builder, which drops a zombie signal once the peer has
    /// recovered.
    pub(crate) health_monitor: Arc<RaftHealthMonitor>,

    // -- Type System Marker --
    /// Phantom data for type parameter anchoring
    _marker: PhantomData<T>,
}

#[async_trait]
impl<T> Transport<T> for GrpcTransport<T>
where
    T: TypeConfig,
{
    async fn pre_warm_connections(
        &self,
        peers: Vec<NodeMeta>,
    ) -> Result<()> {
        if peers.is_empty() {
            info!("No replication peers found");
            return Ok(());
        }

        let conn_types = ConnectionType::all();
        // Materialize task futures to a Vec
        let mut tasks = Vec::new();
        for peer in &peers {
            for conn_type in &conn_types {
                let peer_id = peer.id;
                // Same form as `Membership::get_address`, so later RPCs hit this cache entry.
                let addr = address_str(&peer.address);
                let conn_type = conn_type.clone();
                let fut = async move {
                    match self.get_or_create_channel(peer_id, conn_type.clone(), addr).await {
                        Ok(channel) => {
                            info!("Pre-warmed {:?} connection to node {}", conn_type, peer_id);
                            Ok(channel)
                        }
                        Err(e) => {
                            debug!(
                                "Failed to pre-warm {:?} connection to node {}: {}",
                                conn_type, peer_id, e
                            );
                            Err(())
                        }
                    }
                };
                tasks.push(fut);
            }
        }

        // Rate-limit concurrent futures
        futures::stream::iter(tasks)
            .buffer_unordered(10)
            .for_each(|result| async move {
                if result.is_err() {
                    // Use debug level - pre-warming failures during startup are expected
                    debug!("Connection pre-warming failed for one or more peers");
                }
            })
            .await;

        info!("Connection pre-warming completed");
        Ok(())
    }

    async fn check_cluster_is_ready(
        &self,
        voters: Vec<NodeMeta>,
    ) -> Result<()> {
        info!("check_cluster_is_ready...");
        let mut tasks = FuturesUnordered::new();

        let settings = self.config.network.clone();
        let raft = self.config.raft.clone();
        let retry = self.config.retry.clone();
        let startup_quorum_timeout = raft.membership.startup_quorum_timeout;

        let mut peer_ids = Vec::new();
        for peer in voters {
            let peer_id = peer.id;
            debug!("check_cluster_is_ready for peer: {}", peer_id);
            peer_ids.push(peer_id);
            let addr: String = peer.address.clone();

            let settings = settings.clone();
            let cluster_healthcheck_probe_service_name =
                raft.membership.cluster_healthcheck_probe_service_name.clone();

            tasks.push(async move {
                match task_with_timeout_and_exponential_backoff(
                    move || {
                        HealthChecker::check_peer_is_ready(
                            addr.clone(),
                            settings.clone(),
                            cluster_healthcheck_probe_service_name.clone(),
                        )
                    },
                    retry.membership,
                )
                .await
                {
                    Ok(response) => {
                        debug!("healthcheck: {:?} response: {:?}", peer.address, response);

                        Ok(response)
                    }
                    Err(e) => {
                        warn!("Received RPC error: {}", e);
                        Err(e)
                    }
                }
            });
        }

        // This node counts as one member of the cluster, so the peers still needed for a
        // majority are `majority - 1`. Return as soon as that many are healthy: a peer that is
        // slow or down must not hold back a cluster that can already elect and commit.
        let majority = majority_count(peer_ids.len() + 1);
        let peers_needed = majority - 1;

        let mut healthy_peers = 0;
        let reached = tokio::select! {
            reached = async {
                if peers_needed == 0 {
                    return true;
                }
                while let Some(result) = tasks.next().await {
                    match result {
                        Ok(_) => {
                            healthy_peers += 1;
                            if healthy_peers >= peers_needed {
                                return true;
                            }
                        }
                        Err(e) => error!("Peer check failed: {:?}", e),
                    }
                }
                false
            } => reached,
            _ = tokio::time::sleep(startup_quorum_timeout) => {
                warn!(
                    "check_cluster_is_ready timed out after {:?}: {} of {} needed peer(s) healthy",
                    startup_quorum_timeout, healthy_peers, peers_needed
                );
                false
            }
        };

        if reached {
            info!(
                "Startup health check passed: {} healthy peer(s) plus this node reach a majority of {}",
                healthy_peers, majority
            );
            Ok(())
        } else {
            error!(
                "CLUSTER IS NOT READY: {} healthy peer(s) of {} needed for a majority",
                healthy_peers, peers_needed
            );
            Err(MembershipError::ClusterIsNotReady.into())
        }
    }

    async fn send_cluster_update(
        &self,
        req: ClusterConfChangeRequest,
        retry: &RetryPolicies,
        membership: Arc<MOF<T>>,
    ) -> Result<ClusterUpdateResult> {
        debug!("Sending cluster configuration update requests");

        // Get voting members (control plane operation)
        let peers = membership.voters();
        if peers.is_empty() {
            warn!("No voting members available for cluster update");
            return Err(NetworkError::EmptyPeerList {
                request_type: "send_cluster_update",
            }
            .into());
        }

        let mut tasks = FuturesUnordered::new();
        let mut peer_ids = HashSet::new();

        for peer in peers {
            let peer_id = peer.id;
            if peer_id == self.my_id || peer_ids.contains(&peer_id) {
                continue; // Skip self and duplicates
            }
            peer_ids.insert(peer_id);

            // Real-time connection fetch for control operations
            let channel = match self
                .get_peer_channel(
                    peer_id,
                    ConnectionType::Control,
                    membership.get_address(peer_id),
                )
                .await
            {
                Some(chan) => chan,
                None => {
                    error!("Failed to get control channel for peer {}", peer_id);
                    continue;
                }
            };

            let req_clone = req.clone();
            let closure = move || {
                let channel = channel.clone();
                let mut client = ClusterManagementServiceClient::new(channel)
                    .send_compressed(CompressionEncoding::Gzip)
                    .accept_compressed(CompressionEncoding::Gzip);
                let req = req_clone.clone();
                async move { client.update_cluster_conf(tonic::Request::new(req)).await }
            };

            let policy = retry.membership;
            let my_id = self.my_id;
            let task_handle = task::spawn(async move {
                match grpc_task_with_timeout_and_exponential_backoff(
                    "update_cluster_conf",
                    closure,
                    policy,
                )
                .await
                {
                    Ok(response) => {
                        debug!(
                            "[send_cluster_update | {my_id}->{peer_id}] sync_cluster_conf response: {:?}",
                            response
                        );
                        let res = response.into_inner();

                        Ok(res)
                    }
                    Err(e) => {
                        warn!(
                            "[send_cluster_update | {my_id}->{peer_id}] Received RPC error: {}",
                            e
                        );
                        Err(e)
                    }
                }
            });
            tasks.push(task_handle.boxed());
        }

        let mut responses = Vec::new();
        while let Some(result) = tasks.next().await {
            match result {
                Ok(r) => responses.push(r),
                Err(e) => {
                    error!("[send_cluster_update] Task failed with error: {:?}", &e);
                    responses.push(Err(Error::from(NetworkError::TaskFailed(e))));
                }
            }
        }

        Ok(ClusterUpdateResult {
            peer_ids,
            responses,
        })
    }

    async fn send_pre_vote_request(
        &self,
        peer_id: u32,
        request: VoteRequest,
        retry: &RetryPolicies,
        membership: Arc<MOF<T>>,
    ) -> Result<VoteResponse> {
        // Real-time connection fetch for control operations (same pattern as join_cluster).
        let channel = self
            .get_peer_channel(
                peer_id,
                ConnectionType::Control,
                membership.get_address(peer_id),
            )
            .await
            .ok_or(NetworkError::PeerConnectionNotFound(peer_id))?;

        let req_clone = request;
        let closure = move || {
            let channel = channel.clone();
            let mut client = RaftElectionServiceClient::new(channel)
                .send_compressed(CompressionEncoding::Gzip)
                .accept_compressed(CompressionEncoding::Gzip);
            async move { client.pre_vote(tonic::Request::new(req_clone)).await }
        };
        let policy = retry.election;
        let my_id = self.my_id;
        match grpc_task_with_timeout_and_exponential_backoff("pre_vote", closure, policy).await {
            Ok(response) => {
                let res = response.into_inner();
                debug!(
                    "[send_pre_vote_request | {my_id}->{peer_id}] pre_vote response: {:?}",
                    res
                );
                Ok(res)
            }
            Err(e) => {
                // Debug, not error: a single peer RPC failure here is routinely
                // caused by the peer not being ready yet (e.g. cluster bootstrap
                // race) and resolves itself on the next election round (#428).
                debug!(
                    "[send_pre_vote_request | {my_id}->{peer_id}] Received RPC error: {}",
                    e
                );
                Err(e)
            }
        }
    }

    async fn send_vote_request(
        &self,
        peer_id: u32,
        request: VoteRequest,
        retry: &RetryPolicies,
        membership: Arc<MOF<T>>,
    ) -> Result<VoteResponse> {
        // Real-time connection fetch for control operations (same pattern as join_cluster).
        let channel = self
            .get_peer_channel(
                peer_id,
                ConnectionType::Control,
                membership.get_address(peer_id),
            )
            .await
            .ok_or(NetworkError::PeerConnectionNotFound(peer_id))?;

        let req_clone = request;
        let closure = move || {
            let channel = channel.clone();
            let mut client = RaftElectionServiceClient::new(channel)
                .send_compressed(CompressionEncoding::Gzip)
                .accept_compressed(CompressionEncoding::Gzip);
            async move { client.request_vote(tonic::Request::new(req_clone)).await }
        };
        let policy = retry.election;
        let my_id = self.my_id;
        match grpc_task_with_timeout_and_exponential_backoff("request_vote", closure, policy).await
        {
            Ok(response) => {
                let res = response.into_inner();
                debug!(
                    "[send_vote_request | {my_id}->{peer_id}] vote response: {:?}",
                    res
                );
                Ok(res)
            }
            Err(e) => {
                // Debug, not error: a single peer RPC failure here is routinely
                // caused by the peer not being ready yet (e.g. cluster bootstrap
                // race) and resolves itself on the next election round (#428).
                debug!(
                    "[send_vote_request | {my_id}->{peer_id}] Received RPC error: {}",
                    e
                );
                Err(e)
            }
        }
    }

    async fn join_cluster(
        &self,
        leader_id: u32,
        request: d_engine_proto::server::cluster::JoinRequest,
        retry: BackoffPolicy,
        membership: Arc<MOF<T>>,
    ) -> Result<JoinResponse> {
        debug!("Initiating cluster join via leader {}", leader_id);

        // Real-time connection fetch for control operations
        let channel = self
            .get_peer_channel(
                leader_id,
                ConnectionType::Control,
                membership.get_address(leader_id),
            )
            .await
            .ok_or(NetworkError::PeerConnectionNotFound(leader_id))?;

        let closure = move || {
            let channel = channel.clone();
            let mut client = ClusterManagementServiceClient::new(channel)
                .send_compressed(CompressionEncoding::Gzip)
                .accept_compressed(CompressionEncoding::Gzip);
            let req = request.clone();
            async move { client.join_cluster(tonic::Request::new(req)).await }
        };

        let my_id = self.my_id;
        let response =
            grpc_task_with_timeout_and_exponential_backoff("join_cluster", closure, retry).await?;
        debug!(
            "[join_cluster | {my_id}->{leader_id}]Join cluster response: {:?}",
            response
        );
        Ok(response.into_inner())
    }

    async fn discover_leader(
        &self,
        request: LeaderDiscoveryRequest,
        rpc_enable_compression: bool,
        membership: Arc<MOF<T>>,
    ) -> Result<Vec<LeaderDiscoveryResponse>> {
        debug!("Starting leader discovery for node {}", request.node_id);

        let member_ids: Vec<_> = membership.voters().iter().map(|m| m.id).collect();

        let tasks = member_ids.into_iter().map(|member_id| {
            self.process_member(
                member_id,
                membership.get_address(member_id),
                request.clone(),
                rpc_enable_compression,
            )
        });

        let my_id = self.my_id;
        let results = futures::stream::iter(tasks).buffer_unordered(10).collect::<Vec<_>>().await;
        debug!("[discover_leader | {my_id} ] Discover leader results.");
        Ok(results.into_iter().flatten().collect())
    }

    // Add this to the Transport trait implementation
    async fn send_snapshot(
        &self,
        peer_id: u32,
        metadata: d_engine_proto::server::storage::SnapshotMetadata,
        leader_term: u64,
        state_machine_handler: Arc<SMHOF<T>>,
        membership: Arc<MOF<T>>,
        config: SnapshotConfig,
    ) -> Result<()> {
        debug!(%peer_id, "Pushing snapshot to lagging peer");

        let bulk_channel = self
            .get_peer_channel(
                peer_id,
                ConnectionType::Bulk,
                membership.get_address(peer_id),
            )
            .await
            .ok_or(NetworkError::PeerConnectionNotFound(peer_id))?;

        let data_stream = state_machine_handler
            .load_snapshot_data(metadata, leader_term)
            .await
            .map_err(|e| {
                error!(%peer_id, "Failed to load snapshot data: {:?}", e);
                e
            })?;

        BackgroundSnapshotTransfer::<T>::run_push_transfer(
            peer_id,
            data_stream,
            bulk_channel,
            config,
        )
        .await
    }

    async fn open_replication_stream(
        &self,
        peer_id: u32,
        membership: Arc<MOF<T>>,
        compress: bool,
        send_queue_capacity: usize,
    ) -> Result<ReplicationStream> {
        debug!(%peer_id, "Opening persistent bidi replication stream");

        let channel = self
            .get_peer_channel(
                peer_id,
                ConnectionType::Data,
                membership.get_address(peer_id),
            )
            .await
            .ok_or(NetworkError::PeerConnectionNotFound(peer_id))?;

        // Bounded send channel provides natural backpressure to the Raft loop.
        let (req_tx, req_rx) = mpsc::channel::<AppendEntriesRequest>(send_queue_capacity);
        let req_stream = ReceiverStream::new(req_rx);

        let mut client = RaftReplicationServiceClient::new(channel);
        if compress {
            client = client
                .send_compressed(CompressionEncoding::Gzip)
                .accept_compressed(CompressionEncoding::Gzip);
        }
        let response = match client.stream_append_entries(tonic::Request::new(req_stream)).await {
            Ok(r) => {
                // TCP handshake confirmed: reset failure counter to prevent false zombie signals.
                self.health_monitor.record_success(peer_id).await;
                r
            }
            Err(e) => {
                // Actual TCP failure: drop the stale connection so the next attempt opens a
                // fresh one, and count the failure so zombie detection can fire.
                self.on_peer_stream_failed(peer_id).await;
                return Err(NetworkError::TonicStatusError(Box::new(e)).into());
            }
        };

        let receiver = response.into_inner().boxed();

        Ok(ReplicationStream {
            sender: req_tx,
            receiver,
        })
    }
}

impl<T> GrpcTransport<T>
where
    T: TypeConfig,
{
    /// Returns the transport and the receiver of zombie signals: the id of a peer whose
    /// RPCs failed `raft.membership.zombie.threshold` times in a row.
    pub(crate) fn new(
        node_id: u32,
        config: RaftNodeConfig,
    ) -> (Self, mpsc::Receiver<u32>) {
        let zombie = &config.raft.membership.zombie;
        let (health_monitor, zombie_rx) =
            RaftHealthMonitor::new_with_grace(zombie.threshold, zombie.startup_grace);
        let transport = Self {
            my_id: node_id,
            connection_cache: ConnectionCache::new(config.network.clone()),
            health_monitor: Arc::new(health_monitor),
            config,
            _marker: PhantomData,
        };
        (transport, zombie_rx)
    }

    /// Called when a peer's replication stream breaks. Drops the cached connections to
    /// the peer, so the next attempt opens a fresh one, and counts a failure toward
    /// zombie detection.
    pub(crate) async fn on_peer_stream_failed(
        &self,
        node_id: u32,
    ) {
        self.connection_cache.remove_node(node_id);
        self.health_monitor.record_failure(node_id).await;
    }

    async fn process_member(
        &self,
        member_id: u32,
        addr: Option<String>,
        request: LeaderDiscoveryRequest,
        rpc_enable_compression: bool,
    ) -> Option<LeaderDiscoveryResponse> {
        match self.get_peer_channel(member_id, ConnectionType::Control, addr).await {
            Some(channel) => {
                let mut client = ClusterManagementServiceClient::new(channel);
                if rpc_enable_compression {
                    client = client
                        .send_compressed(CompressionEncoding::Gzip)
                        .accept_compressed(CompressionEncoding::Gzip);
                }
                client.discover_leader(request).await.ok().map(|res| res.into_inner())
            }
            None => {
                error!(%member_id, "Cannot get a channel to the member");
                None
            }
        }
    }

    /// Returns a connection to `node_id`, reusing the cached one if `addr` is unchanged.
    ///
    /// A missing address or a failed connection counts as one failure toward zombie
    /// detection. A successful connection does not reset the count: tonic connects
    /// lazily, so only an RPC result says the peer is healthy.
    pub(crate) async fn get_peer_channel(
        &self,
        node_id: u32,
        conn_type: ConnectionType,
        addr: Option<String>,
    ) -> Option<Channel> {
        let Some(addr) = addr else {
            self.health_monitor.record_failure(node_id).await;
            return None;
        };
        match self.get_or_create_channel(node_id, conn_type, addr).await {
            Ok(channel) => Some(channel),
            Err(e) => {
                self.health_monitor.record_failure(node_id).await;
                // Use debug level - connection failures during startup are expected
                debug!("Connection to node {} failed: {}", node_id, e);
                None
            }
        }
    }

    /// Fetches (or creates) the cached channel for `node_id`, evicting the cache
    /// entry if the attempt fails. No health-monitor side effects — callers that
    /// need zombie-detection tracking wrap this (see `get_peer_channel`).
    async fn get_or_create_channel(
        &self,
        node_id: u32,
        conn_type: ConnectionType,
        addr: String,
    ) -> Result<Channel> {
        match self.connection_cache.get_channel(node_id, conn_type, addr).await {
            Ok(channel) => Ok(channel),
            Err(e) => {
                // Remove failed connection from cache
                self.connection_cache.remove_node(node_id);
                Err(e)
            }
        }
    }
}
