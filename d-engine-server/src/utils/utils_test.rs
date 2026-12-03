use std::sync::Arc;

use d_engine_core::convert::abs_ceil;
use d_engine_core::convert::safe_kv;
use d_engine_core::convert::safe_vk;
use dashmap::DashSet;

use super::cluster::find_nearest_lower_number;
use crate::utils::cluster::is_majority;

#[test]
fn test_kv_1() {
    let v = safe_kv(1);
    assert_eq!(1, safe_vk(v).unwrap());
    let v = safe_kv(25);
    assert_eq!(25, safe_vk(v).unwrap());
}

#[test]
fn test_kv_2() {
    let i = u64::MAX; //max of u64
    let v = safe_kv(i);
    assert_eq!(i, safe_vk(v).unwrap());
}
#[test]
fn test_kv_3() {
    let v = safe_kv(1);
    assert_eq!(1, safe_vk(v).unwrap());
}

#[test]
fn test_abs_ceil() {
    assert_eq!(1, abs_ceil(0.3));
    assert_eq!(1, abs_ceil(0.5));
    assert_eq!(2, abs_ceil(1.1));
    assert_eq!(2, abs_ceil(1.9));

    let n = 4_f64 / 10.0;
    assert_eq!(1, abs_ceil(n));
}
#[test]
fn test_is_majority() {
    assert!(!is_majority(0, 3));
    assert!(!is_majority(1, 3));
    assert!(is_majority(2, 3));
    assert!(is_majority(3, 3));
}

#[test]
fn test_find_nearest_lower_number() {
    let pool: Arc<DashSet<u64>> = Arc::new(DashSet::new());
    // Populate the DashSet with initial values
    pool.insert(1);
    pool.insert(1000);
    pool.insert(3210);
    pool.insert(1382);
    pool.insert(1483);
    pool.insert(2678);
    pool.insert(1637);
    pool.insert(1902);

    // Target number
    let a: u64 = 1701;

    match find_nearest_lower_number(a, pool.clone()) {
        Some(nearest) => assert_eq!(nearest, 1637),
        None => panic!(),
    }
}
