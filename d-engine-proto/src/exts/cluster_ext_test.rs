use crate::common::NodeStatus;

#[test]
fn test_node_status_is_promotable_promotable() {
    // Promotable is the only promotable status according to is_promotable implementation
    assert!(NodeStatus::Promotable.is_promotable());
}

#[test]
fn test_node_status_is_promotable_other_variants() {
    // Other variants should not be promotable
    assert!(!NodeStatus::ReadOnly.is_promotable());
    assert!(!NodeStatus::Active.is_promotable());
}

#[test]
fn test_node_status_is_i32_promotable() {
    assert!(NodeStatus::is_i32_promotable(NodeStatus::Promotable as i32));
    assert!(!NodeStatus::is_i32_promotable(NodeStatus::ReadOnly as i32));
    assert!(!NodeStatus::is_i32_promotable(NodeStatus::Active as i32));
}
