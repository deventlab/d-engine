//! Tests for the panic record.

use crate::panics;

/// Catches: a hook that misses panics off the test thread, where the engine's own threads run.
#[test]
fn test_panics_on_another_thread_is_recorded() {
    panics::record();
    let seen = panics::count();

    let joined = std::thread::Builder::new()
        .name("worker".into())
        .spawn(|| panic!("injected panic"))
        .unwrap()
        .join();

    assert!(joined.is_err());
    let recorded = panics::since(seen);
    assert_eq!(recorded.len(), 1, "{recorded:?}");
    assert!(recorded[0].contains("worker"), "{}", recorded[0]);
    assert!(recorded[0].contains("injected panic"), "{}", recorded[0]);
}

/// Catches: recording the hook twice, which would count every panic twice.
#[test]
fn test_panics_record_called_twice_counts_once() {
    panics::record();
    panics::record();
    let seen = panics::count();

    let _ = std::thread::spawn(|| panic!("once")).join();

    assert_eq!(panics::since(seen).len(), 1);
}
