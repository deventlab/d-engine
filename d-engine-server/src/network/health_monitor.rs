use std::time::Duration;
use std::time::Instant;

use async_trait::async_trait;
use dashmap::DashMap;
#[cfg(test)]
use mockall::automock;
use tracing::debug;
use tracing::warn;

#[cfg_attr(test, automock)]
#[async_trait]
pub(crate) trait HealthMonitor: Send + Sync + 'static {
    async fn record_failure(
        &self,
        peer_id: u32,
    );
    async fn record_success(
        &self,
        peer_id: u32,
    );
}

pub(crate) struct RaftHealthMonitor {
    pub(crate) failure_counts: DashMap<u32, u32>,
    pub(crate) zombie_threshold: u32,

    started_at: Instant,
    startup_grace: Duration,
}

impl RaftHealthMonitor {
    /// Convenience constructor with no startup grace (existing behavior,
    /// used by tests that don't care about the grace window).
    #[cfg(test)]
    pub(crate) fn new(zombie_threshold: u32) -> Self {
        Self::new_with_grace(zombie_threshold, Duration::ZERO)
    }

    /// `startup_grace`: failures during this window after startup are not reported,
    /// because peers are often still starting too.
    pub(crate) fn new_with_grace(
        zombie_threshold: u32,
        startup_grace: Duration,
    ) -> Self {
        RaftHealthMonitor {
            failure_counts: DashMap::new(),
            zombie_threshold,
            started_at: Instant::now(),
            startup_grace,
        }
    }
}

#[async_trait]
impl HealthMonitor for RaftHealthMonitor {
    async fn record_failure(
        &self,
        node_id: u32,
    ) {
        let mut count = self.failure_counts.entry(node_id).or_insert(0);
        *count += 1;
        if *count < self.zombie_threshold {
            return;
        }
        if self.started_at.elapsed() < self.startup_grace {
            debug!(
                node_id,
                "peer failures not reported: still within startup grace"
            );
            return;
        }
        let failures = *count;
        // Start a new streak, so a peer that stays down is reported again after
        // another `zombie_threshold` failures rather than on every failure.
        *count = 0;
        drop(count);
        // Report only. Removing a member is an operator decision: a peer that keeps
        // failing may simply be restarting.
        warn!(
            node_id,
            failures, "Peer unreachable after repeated connection failures"
        );
    }

    async fn record_success(
        &self,
        node_id: u32,
    ) {
        self.failure_counts.remove(&node_id);
    }
}
