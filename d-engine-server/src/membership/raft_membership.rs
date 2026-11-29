//! Manages the Raft cluster membership as the single source of truth for node
//! roles and configuration.
//!
//! This module:
//! - Tracks all cluster members' metadata (ID, role, term, etc.)
//! - Handles membership configuration changes and versioning
//! - Maintains leader election state
//! - Provides authoritative cluster view for consensus algorithm
//!
//! It knows nothing about the network: connections to peers and peer health
//! belong to the transport. All Raft protocol decisions are made based on the
//! state maintained here.

use std::collections::BTreeSet;
use std::fmt::Debug;
use std::marker::PhantomData;

use async_trait::async_trait;
use d_engine_core::Membership;
use d_engine_core::MembershipError;
use d_engine_core::Result;
use d_engine_core::TypeConfig;
use d_engine_core::ensure_safe_join;
use d_engine_proto::common::MembershipChange;
use d_engine_proto::common::NodeRole::Follower;
use d_engine_proto::common::NodeRole::Learner;
use d_engine_proto::common::NodeStatus;
use d_engine_proto::common::membership_change::Change;
use d_engine_proto::server::cluster::ClusterConfChangeRequest;
use d_engine_proto::server::cluster::ClusterConfUpdateResponse;
use d_engine_proto::server::cluster::ClusterMembership;
use d_engine_proto::server::cluster::NodeMeta;
use tracing::debug;
use tracing::error;
use tracing::info;
use tracing::warn;

use super::MembershipGuard;
use super::MembershipSnapshot;
use crate::utils::net::address_str;

pub struct RaftMembership<T>
where
    T: TypeConfig,
{
    node_id: u32,
    membership: MembershipGuard,
    /// Initial cluster size from configuration (immutable after startup)
    initial_cluster_size: usize,
    /// Sender for committed membership change notifications.
    /// Fires in `notify_config_applied()` after every ConfChange commit.
    membership_notifier_tx: tokio::sync::watch::Sender<MembershipSnapshot>,
    _phantom: PhantomData<T>,
}

impl<T: TypeConfig> Debug for RaftMembership<T> {
    fn fmt(
        &self,
        f: &mut std::fmt::Formatter<'_>,
    ) -> std::fmt::Result {
        f.debug_struct("RaftMembership").field("node_id", &self.node_id).finish()
    }
}

#[async_trait]
impl<T> Membership<T> for RaftMembership<T>
where
    T: TypeConfig,
{
    fn members(&self) -> Vec<NodeMeta> {
        self.membership.blocking_read(|guard| guard.nodes.values().cloned().collect())
    }

    fn replication_peers(&self) -> Vec<NodeMeta> {
        self.membership.blocking_read(|guard| {
            guard
                .nodes
                .values()
                .filter(|node| {
                    node.id != self.node_id
                        && (node.status == NodeStatus::Active as i32
                            || node.status == NodeStatus::Promotable as i32
                            || node.status == NodeStatus::ReadOnly as i32)
                })
                .cloned()
                .collect()
        })
    }

    fn voters(&self) -> Vec<NodeMeta> {
        self.membership.blocking_read(|guard| {
            guard
                .nodes
                .values()
                .filter(|node| node.id != self.node_id && node.status == NodeStatus::Active as i32)
                .cloned()
                .collect()
        })
    }

    fn initial_cluster_size(&self) -> usize {
        self.initial_cluster_size
    }

    fn nodes_with_status(
        &self,
        status: NodeStatus,
    ) -> Vec<NodeMeta> {
        self.membership.blocking_read(|guard| {
            guard
                .nodes
                .values()
                .filter(|node| node.id != self.node_id && node.status == status as i32)
                .cloned()
                .collect()
        })
    }

    fn get_node_status(
        &self,
        node_id: u32,
    ) -> Option<NodeStatus> {
        self.membership.blocking_read(|guard| {
            guard
                .nodes
                .get(&node_id)
                .and_then(|node| NodeStatus::try_from(node.status).ok())
        })
    }

    async fn activate_node(
        &mut self,
        new_node_id: u32,
    ) -> Result<()> {
        let current_voters = self.membership.blocking_read(|guard| {
            guard
                .nodes
                .values()
                .filter(|node| node.status == NodeStatus::Active as i32)
                .count()
        });

        ensure_safe_join(self.node_id, current_voters)?;

        self.membership
            .blocking_write(|guard| {
                if let Some(node) = guard.nodes.get_mut(&new_node_id) {
                    node.status = NodeStatus::Active as i32;
                }
                Ok(())
            })
            .await
    }

    fn get_peers_id_with_condition<F>(
        &self,
        condition: F,
    ) -> Vec<u32>
    where
        F: Fn(i32) -> bool + Send + Sync + 'static,
    {
        self.membership.blocking_read(|guard| {
            guard
                .nodes
                .values()
                .filter(|node| condition(node.role))
                .map(|node| node.id)
                .collect()
        })
    }

    fn retrieve_cluster_membership_config(
        &self,
        current_leader_id: Option<u32>,
    ) -> ClusterMembership {
        self.membership.blocking_read(|guard| ClusterMembership {
            version: guard.cluster_conf_version,
            nodes: guard.nodes.values().cloned().collect(),
            current_leader_id,
        })
    }

    async fn update_cluster_conf_from_leader(
        &self,
        my_id: u32,
        my_current_term: u64,
        current_conf_version: u64,
        current_leader_id: Option<u32>,
        req: &ClusterConfChangeRequest,
    ) -> Result<ClusterConfUpdateResponse> {
        debug!("[{}] update_cluster_conf_from_leader: {:?}", my_id, &req);

        // Validation logic
        let leader_id = if let Some(leader_id) = current_leader_id {
            leader_id
        } else {
            return Err(MembershipError::NoLeaderFound.into());
        };

        if leader_id != req.id {
            return Ok(ClusterConfUpdateResponse::not_leader(
                my_id,
                my_current_term,
                current_conf_version,
            ));
        }

        if my_current_term > req.term {
            return Ok(ClusterConfUpdateResponse::higher_term(
                my_id,
                my_current_term,
                current_conf_version,
            ));
        }

        if self.get_cluster_conf_version() > req.version {
            return Ok(ClusterConfUpdateResponse::version_conflict(
                my_id,
                my_current_term,
                current_conf_version,
            ));
        }

        // Handle configuration changes
        if let Some(membership_change) = &req.change {
            match &membership_change.change {
                Some(Change::AddNode(add)) => {
                    println!("Adding node {} with status {:?}", add.node_id, add.status);
                    let status = NodeStatus::try_from(add.status).unwrap_or(NodeStatus::Promotable);
                    self.add_learner(add.node_id, add.address.clone(), status).await?;
                }
                Some(Change::RemoveNode(remove)) => {
                    self.remove_node(remove.node_id).await?;
                }
                Some(Change::Promote(promote)) => {
                    self.update_single_node(promote.node_id, |node| {
                        if node.role == Learner as i32 {
                            node.role = Follower as i32;
                            Ok(())
                        } else {
                            Err(MembershipError::InvalidPromotion {
                                node_id: promote.node_id,
                                role: node.role,
                            }
                            .into())
                        }
                    })
                    .await?;
                }
                Some(Change::BatchPromote(bp)) => {
                    self.update_multiple_nodes(&bp.node_ids, |node| {
                        if NodeStatus::is_i32_promotable(node.status) {
                            node.status = bp.new_status;
                            node.role = Follower as i32;
                        }
                        Ok(())
                    })
                    .await?;
                    self.update_conf_version(req.version).await;
                    return Ok(ClusterConfUpdateResponse::success(
                        my_id,
                        my_current_term,
                        req.version,
                    ));
                }

                Some(Change::BatchRemove(br)) => {
                    if br.node_ids.contains(&leader_id) {
                        return Err(MembershipError::RemoveNodeIsLeader(leader_id).into());
                    }
                    // Atomic batch removal
                    self.membership
                        .blocking_write(|guard| -> Result<()> {
                            for node_id in &br.node_ids {
                                guard.nodes.remove(node_id);
                            }
                            Ok(())
                        })
                        .await?;
                    self.update_conf_version(req.version).await;
                    return Ok(ClusterConfUpdateResponse::success(
                        my_id,
                        my_current_term,
                        req.version,
                    ));
                }

                None => return Err(MembershipError::InvalidChangeRequest.into()),
            }
        } else {
            return Err(MembershipError::InvalidChangeRequest.into());
        }

        self.update_conf_version(req.version).await;
        Ok(ClusterConfUpdateResponse::success(
            my_id,
            my_current_term,
            self.get_cluster_conf_version(),
        ))
    }

    fn get_cluster_conf_version(&self) -> u64 {
        self.membership.blocking_read(|guard| guard.cluster_conf_version)
    }

    async fn update_conf_version(
        &self,
        version: u64,
    ) {
        self.membership
            .blocking_write(|guard| guard.cluster_conf_version = version)
            .await;
    }

    async fn incr_conf_version(&self) {
        self.membership.blocking_write(|guard| guard.cluster_conf_version += 1).await;
    }

    /// Node can only be added as a learner.
    /// If the node already exists, update should fail
    async fn add_learner(
        &self,
        node_id: u32,
        address: String,
        status: NodeStatus,
    ) -> Result<()> {
        info!("Adding learner node: {} with status: {:?}", node_id, status);
        self.membership
            .blocking_write(|guard| {
                if let Some(existing) = guard.nodes.get(&node_id) {
                    if existing.role == Learner as i32 {
                        // Idempotent: learner already present. This happens when a learner node
                        // applies its own committed AddNode entry while it already has itself
                        // in its initial cluster config. The state is correct; no-op.
                        if existing.address != address {
                            warn!(
                                "[node-{}] AddLearner idempotent: node {} address mismatch \
                                 (stored={}, incoming={}) — keeping stored address",
                                self.node_id, node_id, existing.address, address
                            );
                        } else {
                            info!(
                                "[node-{}] AddLearner: node {} already a learner, treating as idempotent",
                                self.node_id, node_id
                            );
                        }
                        return Ok(());
                    }
                    error!(
                        "[node-{}] Adding a learner node failed: node {} already exists as non-learner role={}",
                        self.node_id, node_id, existing.role
                    );
                    return Err(MembershipError::NodeAlreadyExists(node_id).into());
                }
                guard.nodes.insert(
                    node_id,
                    NodeMeta {
                        id: node_id,
                        address,
                        role: Learner as i32,
                        status: status as i32,
                    },
                );
                info!(
                    "[node-{}] Adding a learner node successed: {} (status={:?})",
                    self.node_id, node_id, status
                );

                Ok(())
            })
            .await
    }

    async fn update_node_status(
        &self,
        node_id: u32,
        status: NodeStatus,
    ) -> Result<()> {
        self.update_single_node(node_id, |node| {
            node.status = status as i32;
            Ok(())
        })
        .await
    }

    async fn remove_node(
        &self,
        node_id: u32,
    ) -> Result<()> {
        // Allow leader self-removal per Raft protocol
        // Leader will step down after applying this config change

        self.membership
            .blocking_write(|guard| {
                guard.nodes.remove(&node_id);
                guard.cluster_conf_version += 1;
                Ok(())
            })
            .await
    }

    async fn force_remove_node(
        &self,
        node_id: u32,
    ) -> Result<()> {
        self.membership
            .blocking_write(|guard| {
                guard.nodes.remove(&node_id);
                guard.cluster_conf_version += 1;
                Ok(())
            })
            .await
    }

    fn contains_node(
        &self,
        node_id: u32,
    ) -> bool {
        self.membership.blocking_read(|guard| guard.nodes.contains_key(&node_id))
    }

    fn retrieve_node_meta(
        &self,
        node_id: u32,
    ) -> Option<NodeMeta> {
        self.membership.blocking_read(|guard| guard.nodes.get(&node_id).cloned())
    }

    fn get_all_nodes(&self) -> Vec<NodeMeta> {
        self.membership.blocking_read(|guard| guard.nodes.values().cloned().collect())
    }

    fn get_address(
        &self,
        node_id: u32,
    ) -> Option<String> {
        self.membership
            .blocking_read(|guard| guard.nodes.get(&node_id).map(|n| address_str(&n.address)))
    }

    async fn apply_config_change(
        &self,
        membership_change: MembershipChange,
    ) -> Result<()> {
        info!("Applying membership change: {:?}", membership_change);
        match membership_change.change {
            Some(Change::AddNode(add)) => {
                // A committed AddNode for a node the local view already has is already reflected:
                // it happens when this node's `initial_cluster` was seeded after the node joined,
                // and it then replays the log entry that added it. Applying it again would fail,
                // and a failed committed membership change is fatal for the node. The existing
                // role is kept, so a voter is never demoted back to a learner.
                if self.retrieve_node_meta(add.node_id).is_some() {
                    return Ok(());
                }

                let status = NodeStatus::try_from(add.status).unwrap_or(NodeStatus::Promotable);
                self.add_learner(add.node_id, add.address, status).await
            }
            Some(Change::RemoveNode(remove)) => self.remove_node(remove.node_id).await,
            Some(Change::Promote(promote)) => {
                self.membership
                    .blocking_write(|guard| {
                        guard
                            .nodes
                            .get_mut(&promote.node_id)
                            .map(|node| {
                                node.role = Follower as i32;
                                node.status = NodeStatus::Active as i32;
                                Ok(())
                            })
                            .unwrap_or_else(|| {
                                Err(MembershipError::NoMetadataFoundForNode {
                                    node_id: promote.node_id,
                                }
                                .into())
                            })
                    })
                    .await
                // self.update_node_role(promote.node_id, Follower as i32).await?;
                // self.update_node_status(promote.node_id, NodeStatus::Active).await
            }
            Some(Change::BatchPromote(bp)) => {
                self.membership
                    .blocking_write(|guard| -> Result<()> {
                        for node_id in &bp.node_ids {
                            let node = guard.nodes.get_mut(node_id).ok_or(
                                MembershipError::NoMetadataFoundForNode { node_id: *node_id },
                            )?;

                            node.role = Follower as i32;
                            node.status = NodeStatus::try_from(bp.new_status)
                                .unwrap_or(NodeStatus::Active)
                                as i32;
                        }
                        Ok(())
                    })
                    .await?;
                Ok(())
            }

            Some(Change::BatchRemove(br)) => {
                // Atomic batch removal
                self.membership
                    .blocking_write(|guard| {
                        for node_id in &br.node_ids {
                            guard.nodes.remove(node_id);
                        }
                        guard.cluster_conf_version += 1;
                        Ok(())
                    })
                    .await
            }
            None => Ok(()),
        }
    }

    fn notify_config_applied(
        &self,
        index: u64,
    ) {
        let snapshot = self.membership.blocking_read(|guard| {
            let mut members = BTreeSet::new();
            let mut learners = BTreeSet::new();
            for node in guard.nodes.values() {
                if node.role == Learner as i32 {
                    learners.insert(node.id);
                } else {
                    members.insert(node.id);
                }
            }
            MembershipSnapshot {
                members,
                learners,
                committed_index: index,
            }
        });
        // send_replace never fails — silently drops the value if all receivers are gone.
        self.membership_notifier_tx.send_replace(snapshot);
        info!("Membership change committed at index {}", index);
    }

    async fn can_rejoin(
        &self,
        node_id: u32,
        role: i32,
    ) -> Result<()> {
        // New nodes must be learners
        if role != Learner as i32 {
            return Err(MembershipError::NotLearner.into());
        }

        if !self.contains_node(node_id) {
            return Ok(());
        }

        // Node already exists in membership - cannot rejoin unless it was removed
        Err(MembershipError::NodeAlreadyExists(node_id).into())
    }
}

impl<T> RaftMembership<T>
where
    T: TypeConfig,
{
    /// Call [`subscribe_membership`] on the returned `Self` to obtain a
    /// `watch::Receiver<MembershipSnapshot>` for in-process change notifications.
    pub(crate) fn new(
        node_id: u32,
        initial_nodes: Vec<NodeMeta>,
    ) -> Self {
        let initial_cluster_size = initial_nodes.len();

        // Build the initial snapshot from the configured nodes so that the
        // first `borrow()` on any receiver returns a valid state.
        let initial_snapshot = {
            let mut members = BTreeSet::new();
            let mut learners = BTreeSet::new();
            for node in &initial_nodes {
                if node.role == Learner as i32 {
                    learners.insert(node.id);
                } else {
                    members.insert(node.id);
                }
            }
            MembershipSnapshot {
                members,
                learners,
                committed_index: 0,
            }
        };
        let (membership_notifier_tx, _initial_rx) = tokio::sync::watch::channel(initial_snapshot);
        Self {
            node_id,
            membership: MembershipGuard::new(initial_nodes, 0),
            initial_cluster_size,
            _phantom: PhantomData,
            membership_notifier_tx,
        }
    }

    /// Subscribe to committed membership change notifications.
    ///
    /// The returned receiver immediately has the current snapshot available
    /// via `borrow()` — no need to wait for a change event.
    pub fn subscribe_membership(&self) -> tokio::sync::watch::Receiver<MembershipSnapshot> {
        self.membership_notifier_tx.subscribe()
    }

    /// Updates a single node atomically
    pub(super) async fn update_single_node(
        &self,
        node_id: u32,
        f: impl FnOnce(&mut NodeMeta) -> Result<()>,
    ) -> Result<()> {
        self.membership
            .blocking_write(|guard| {
                guard.nodes.get_mut(&node_id).map(f).unwrap_or_else(|| {
                    Err(MembershipError::NoMetadataFoundForNode { node_id }.into())
                })
            })
            .await
    }

    /// Updates multiple nodes in a batch
    pub(super) async fn update_multiple_nodes(
        &self,
        node_ids: &[u32],
        f: impl Fn(&mut NodeMeta) -> Result<()>,
    ) -> Result<()> {
        self.membership
            .blocking_write(|guard| {
                for node_id in node_ids {
                    if let Some(node) = guard.nodes.get_mut(node_id) {
                        f(node)?;
                    }
                }
                Ok(())
            })
            .await
    }

    #[cfg(test)]
    pub(crate) fn get_role_by_node_id(
        &self,
        node_id: u32,
    ) -> Option<i32> {
        self.membership.blocking_read(|guard| guard.nodes.get(&node_id).map(|n| n.role))
    }
}
