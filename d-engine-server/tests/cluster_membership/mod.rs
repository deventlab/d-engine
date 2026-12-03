//! # Cluster Membership Tests
//!
//! Tests dynamic node joining and cluster membership changes.
//!
//! ## Test Coverage
//!
//! - `join_cluster_concurrent_joins_embedded.rs` - Two nodes join at the same time, catch up
//!   from the leader's snapshot while the leader serves reads and writes
//! - `removed_learner_rejoins_with_same_disk_embedded.rs` - A removed learner restarts on its
//!   old disk, joins again under the same id, and catches up

mod join_cluster_concurrent_joins_embedded;
mod removed_learner_rejoins_with_same_disk_embedded;
