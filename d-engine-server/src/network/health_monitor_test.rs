use std::time::Duration;

use tracing_test::traced_test;

use super::*;

const UNREACHABLE: &str = "Peer unreachable after repeated connection failures";

#[tokio::test]
#[traced_test]
async fn test_record_failure_increments_count() {
    let monitor = RaftHealthMonitor::new(3);
    let node_id = 42;

    monitor.record_failure(node_id).await;
    monitor.record_failure(node_id).await;
    let count = monitor.failure_counts.get(&node_id).map(|v| *v).unwrap_or(0);
    assert_eq!(count, 2);
}

#[tokio::test]
#[traced_test]
async fn test_record_success_resets_count() {
    let monitor = RaftHealthMonitor::new(3);
    let node_id = 7;

    monitor.record_failure(node_id).await;
    monitor.record_failure(node_id).await;
    monitor.record_success(node_id).await;
    let count = monitor.failure_counts.get(&node_id);
    assert!(count.is_none());
}

/// The warning is logged when a peer's failures reach the threshold, not before, and
/// the count starts over so the next streak is counted from zero.
#[tokio::test]
#[traced_test]
async fn test_unreachable_warning_is_logged_at_threshold_and_count_starts_over() {
    let monitor = RaftHealthMonitor::new(2);
    let node_id = 1;

    monitor.record_failure(node_id).await;
    assert!(
        !logs_contain(UNREACHABLE),
        "no warning before the threshold"
    );

    monitor.record_failure(node_id).await;
    assert!(logs_contain(UNREACHABLE), "warning at the threshold");
    assert_eq!(monitor.failure_counts.get(&node_id).map(|v| *v), Some(0));
}

/// A peer that stays down is reported once per streak of `threshold` failures, not on
/// every failure.
#[tokio::test]
#[traced_test]
async fn test_peer_that_stays_down_is_reported_once_per_streak() {
    let monitor = RaftHealthMonitor::new(2);
    let node_id = 1;

    for _ in 0..5 {
        monitor.record_failure(node_id).await;
    }

    logs_assert(|lines: &[&str]| {
        let warnings = lines.iter().filter(|l| l.contains(UNREACHABLE)).count();
        if warnings == 2 {
            Ok(())
        } else {
            Err(format!(
                "expected 2 warnings for 5 failures at threshold 2, got {warnings}"
            ))
        }
    });
}

/// A success between failures clears the count, so failures on either side of it are
/// not added up.
#[tokio::test]
#[traced_test]
async fn test_record_success_clears_failure_count() {
    let monitor = RaftHealthMonitor::new(2);
    let node_id = 7;

    monitor.record_failure(node_id).await;
    monitor.record_success(node_id).await;
    monitor.record_failure(node_id).await;

    assert!(!logs_contain(UNREACHABLE), "counter reset by success");
}

/// Right after startup, peers are often still starting: failures are counted but not
/// reported.
#[tokio::test]
#[traced_test]
async fn test_no_warning_within_startup_grace() {
    let monitor = RaftHealthMonitor::new_with_grace(1, Duration::from_secs(60));
    let node_id = 1;

    monitor.record_failure(node_id).await;

    assert!(!logs_contain(UNREACHABLE));
    assert_eq!(monitor.failure_counts.get(&node_id).map(|v| *v), Some(1));
}
