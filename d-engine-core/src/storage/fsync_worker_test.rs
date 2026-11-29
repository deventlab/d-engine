//! Direct, isolated unit tests for `FsyncWorker`.
//!
//! This module is a child of `fsync_worker` (see the `#[path = ...] mod
//! fsync_worker_test;` at the bottom of `fsync_worker.rs`), so it can construct
//! `FsyncWorker` directly and inspect its private fields (`inflight` /
//! `pending_max` / `pending_replies` / `generation`) without going through
//! `RaftLogCore`'s append/flush pipeline at all. `run_until_caught_up` is a
//! plain sync fn, so most tests need no tokio runtime.
//!
//! Scope: protocol/logic correctness of `FsyncWorker`'s own state machine.
//! Not performance — see `benches/` for throughput regression guards.

use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use d_engine_proto::common::LogId;
use tokio::sync::mpsc;
use tokio::sync::oneshot;

use super::*;
use crate::InternalEvent;
use crate::MockStorageEngine;
use crate::Result;

/// Build a bare `FsyncWorker` over a mock storage engine — no tokio runtime, no
/// `RaftLogCore`. `internal_event_tx` is `None`, so the worker never sends
/// `FsyncCompleted`; tests that need to observe completion wire their own.
fn minimal_worker(storage: Arc<MockStorageEngine>) -> Arc<FsyncWorker<MockStorageEngine>> {
    Arc::new(FsyncWorker::new(
        1,
        storage,
        Arc::new(AtomicBool::new(false)),
        None,
    ))
}

// ── Initial state ──────────────────────────────────────────────────────────

/// `FsyncWorker::new()` starts with no work pending and no fence armed.
///
/// Expected:
///   - `inflight == false`, `pending_max == 0`, `pending_replies` empty, `generation == 0`.
#[test]
fn test_new_initializes_empty_state() {
    let worker = minimal_worker(Arc::new(MockStorageEngine::new()));

    assert!(
        !worker.inflight.load(Ordering::Acquire),
        "inflight must start false"
    );
    assert_eq!(
        worker.pending_max.lock().index,
        0,
        "pending_max must start at 0"
    );
    assert!(
        worker.pending_replies.lock().is_empty(),
        "pending_replies must start empty"
    );
    assert_eq!(
        worker.generation.load(Ordering::Acquire),
        0,
        "generation must start at 0"
    );
}

// ── fence_reset() ────────────────────────────────────────────────────────────

// ── submit() ─────────────────────────────────────────────────────────────

/// `submit()` records the high-water mark — a smaller, later `mark` must not
/// regress it.
#[test]
fn test_submit_pending_max_uses_fetch_max_not_last_write() {
    let worker = minimal_worker(Arc::new(MockStorageEngine::new()));

    // Pretend a round is in flight so submit() only records state.
    worker.inflight.store(true, Ordering::Release);

    worker.submit(
        LogId {
            term: 1,
            index: 100,
        },
        vec![],
    );
    worker.submit(LogId { term: 1, index: 50 }, vec![]);

    assert_eq!(
        worker.pending_max.lock().index,
        100,
        "pending_max must stay at the high-water mark (100), not regress to 50"
    );
}

/// The first `submit()` call wins the CAS and flips `inflight` to `true`
/// synchronously.
#[tokio::test]
async fn test_submit_first_call_sets_inflight_true() {
    let (storage, _flush_gate) =
        MockStorageEngine::gated_flush("submit_first_call_sets_inflight_true".into());
    let worker = minimal_worker(Arc::new(storage));

    worker.submit(LogId { term: 1, index: 1 }, vec![]);

    assert!(
        worker.inflight.load(Ordering::Acquire),
        "inflight must be true immediately after the first submit() wins the CAS"
    );
}

/// A `submit()` call while a round is in flight must not spawn a second task.
#[test]
fn test_submit_second_call_does_not_spawn_second_task_while_inflight() {
    let (storage, flush_call_count) = MockStorageEngine::with_flush_counter(
        "submit_second_call_does_not_spawn_second_task_while_inflight".into(),
    );
    let worker = minimal_worker(Arc::new(storage));

    worker.inflight.store(true, Ordering::Release);

    let (tx, mut rx) = oneshot::channel::<Result<()>>();
    worker.submit(LogId { term: 1, index: 1 }, vec![tx]);

    assert_eq!(
        worker.pending_max.lock().index,
        1,
        "submit() must record pending_max"
    );
    assert_eq!(
        worker.pending_replies.lock().len(),
        1,
        "submit() must queue the reply"
    );
    assert!(rx.try_recv().is_err(), "queued reply must still be pending");
    assert_eq!(
        flush_call_count.load(Ordering::Acquire),
        0,
        "losing the CAS must not trigger a physical flush"
    );
}

// ── run_until_caught_up() ────────────────────────────────────────────────

/// With nothing pending, `run_until_caught_up` clears `inflight` and returns
/// without flushing.
#[test]
fn test_run_until_caught_up_returns_immediately_when_nothing_pending() {
    let (storage, flush_call_count) = MockStorageEngine::with_flush_counter(
        "run_until_caught_up_returns_immediately_when_nothing_pending".into(),
    );
    let worker = minimal_worker(Arc::new(storage));
    worker.inflight.store(true, Ordering::Release);

    worker.run_until_caught_up();

    assert!(
        !worker.inflight.load(Ordering::Acquire),
        "inflight must be cleared"
    );
    assert_eq!(
        flush_call_count.load(Ordering::Acquire),
        0,
        "no flush when nothing pending"
    );
}

/// A successful physical flush sends `FsyncCompleted` for the round's mark.
#[test]
fn test_run_until_caught_up_sends_fsync_completed_on_success() {
    let (storage, _flush_call_count) = MockStorageEngine::with_flush_counter(
        "run_until_caught_up_sends_fsync_completed_on_success".into(),
    );
    let (tx, mut rx) = mpsc::unbounded_channel();
    let worker = Arc::new(FsyncWorker::new(
        1,
        Arc::new(storage),
        Arc::new(AtomicBool::new(false)),
        Some(tx),
    ));

    worker.inflight.store(true, Ordering::Release);
    *worker.pending_max.lock() = LogId { term: 1, index: 5 };

    worker.run_until_caught_up();

    match rx.try_recv().expect("must emit FsyncCompleted") {
        InternalEvent::FsyncCompleted { mark, sent_at: _ } => {
            assert_eq!(
                mark,
                LogId { term: 1, index: 5 },
                "must report the round's mark"
            );
        }
        other => panic!("expected FsyncCompleted, got {other:?}"),
    }
}

/// A failed physical flush does NOT send `FsyncCompleted` — it poisons and
/// notifies a `FatalError` instead.
#[test]
fn test_run_until_caught_up_does_not_send_fsync_completed_on_flush_failure() {
    let storage = MockStorageEngine::always_failing_flush(
        "run_until_caught_up_does_not_send_fsync_completed_on_flush_failure".into(),
    );
    let (tx, mut rx) = mpsc::unbounded_channel();
    let worker = Arc::new(FsyncWorker::new(
        1,
        Arc::new(storage),
        Arc::new(AtomicBool::new(false)),
        Some(tx),
    ));

    worker.inflight.store(true, Ordering::Release);
    *worker.pending_max.lock() = LogId { term: 1, index: 5 };

    worker.run_until_caught_up();

    while let Ok(event) = rx.try_recv() {
        assert!(
            !matches!(event, InternalEvent::FsyncCompleted { .. }),
            "a failed flush must not emit FsyncCompleted, got {event:?}"
        );
    }
}

/// A failed physical flush sends `Err` (not a hang, not `Ok`) to queued replies.
#[test]
fn test_run_until_caught_up_sends_err_to_replies_on_flush_failure() {
    let storage = MockStorageEngine::always_failing_flush(
        "run_until_caught_up_sends_err_to_replies_on_flush_failure".into(),
    );
    let worker = minimal_worker(Arc::new(storage));

    let (tx, mut rx) = oneshot::channel::<Result<()>>();
    worker.inflight.store(true, Ordering::Release);
    *worker.pending_max.lock() = LogId { term: 1, index: 5 };
    worker.pending_replies.lock().push(tx);

    worker.run_until_caught_up();

    assert!(
        rx.try_recv().expect("reply must have been answered").is_err(),
        "a failed flush must send Err to queued replies"
    );
}

/// The reset fence: a round whose generation no longer matches at completion
/// must be discarded — no `FsyncCompleted`, replies get `Err`.
#[test]
fn test_run_until_caught_up_discards_stale_generation_result_without_advancing() {
    // `Arc::new_cyclic` lets the mock's flush() closure bump the worker's own
    // `generation` field — the worker owns the mock, so the closure needs a
    // `Weak` upgraded at flush time.
    let worker: Arc<FsyncWorker<MockStorageEngine>> =
        Arc::new_cyclic(|weak: &std::sync::Weak<FsyncWorker<MockStorageEngine>>| {
            let weak_in_mock = weak.clone();
            let mut mock = MockStorageEngine::new();
            mock.expect_flush().returning(move || {
                if let Some(w) = weak_in_mock.upgrade() {
                    w.generation.fetch_add(1, Ordering::AcqRel);
                }
                Ok(())
            });
            FsyncWorker::new(1, Arc::new(mock), Arc::new(AtomicBool::new(false)), None)
        });

    let (tx, mut rx) = oneshot::channel::<Result<()>>();
    worker.inflight.store(true, Ordering::Release);
    *worker.pending_max.lock() = LogId { term: 1, index: 5 };
    worker.pending_replies.lock().push(tx);

    worker.run_until_caught_up();

    assert!(
        rx.try_recv().expect("reply must have been answered").is_err(),
        "a stale-generation result must send Err, not a resurrected Ok"
    );
}

/// A failed physical flush must poison the node even when a truncation / reset
/// bumps `generation` while the flush is in flight.
///
/// Scenario: a follower's fdatasync for entries 1..=10 fails (EIO) at the same
/// moment a new leader's conflict truncation bumps `generation`. The stale-generation
/// fence only decides whether a *successful* result may be published; it must never
/// swallow a *failure*. Otherwise the node keeps running, a later fsync may report
/// success over pages the kernel already gave up on, and `durable_index` could
/// advance past data that is not on disk.
///
/// Expected:
///   - `poisoned == true`
///   - a `FatalError` event is sent
///   - no `FsyncCompleted` is sent
#[test]
fn test_run_until_caught_up_poisons_on_flush_failure_even_when_generation_changed() {
    let poisoned = Arc::new(AtomicBool::new(false));
    let (tx, mut rx) = mpsc::unbounded_channel();

    let worker: Arc<FsyncWorker<MockStorageEngine>> = Arc::new_cyclic({
        let poisoned = poisoned.clone();
        move |weak: &std::sync::Weak<FsyncWorker<MockStorageEngine>>| {
            let weak_in_mock = weak.clone();
            let mut mock = MockStorageEngine::new();
            mock.expect_flush().returning(move || {
                // Truncation lands while the fdatasync is in flight, then it fails.
                if let Some(w) = weak_in_mock.upgrade() {
                    w.generation.fetch_add(1, Ordering::AcqRel);
                }
                Err(crate::Error::Fatal("simulated fdatasync EIO".into()))
            });
            FsyncWorker::new(1, Arc::new(mock), poisoned, Some(tx))
        }
    });

    worker.inflight.store(true, Ordering::Release);
    *worker.pending_max.lock() = LogId { term: 1, index: 10 };

    worker.run_until_caught_up();

    assert!(
        poisoned.load(Ordering::Acquire),
        "a failed fsync must poison the node even if generation changed mid-flight"
    );

    let mut saw_fatal = false;
    while let Ok(event) = rx.try_recv() {
        match event {
            InternalEvent::FatalError { .. } => saw_fatal = true,
            InternalEvent::FsyncCompleted { .. } => {
                panic!("a failed flush must not emit FsyncCompleted")
            }
            _ => {}
        }
    }
    assert!(saw_fatal, "a failed fsync must notify FatalError");
}

/// The other half of the fence: a matching generation accepts the result —
/// `FsyncCompleted` emitted, replies resolve `Ok`.
#[test]
fn test_run_until_caught_up_accepts_result_when_generation_unchanged() {
    let (storage, _flush_call_count) = MockStorageEngine::with_flush_counter(
        "run_until_caught_up_accepts_result_when_generation_unchanged".into(),
    );
    let (tx, mut rx) = mpsc::unbounded_channel();
    let worker = Arc::new(FsyncWorker::new(
        1,
        Arc::new(storage),
        Arc::new(AtomicBool::new(false)),
        Some(tx),
    ));

    // Two unrelated fences happened earlier — generation is 2, not 0.
    worker.bump_generation();
    worker.bump_generation();
    assert_eq!(worker.generation.load(Ordering::Acquire), 2);

    let (reply_tx, mut reply_rx) = oneshot::channel::<Result<()>>();
    worker.inflight.store(true, Ordering::Release);
    *worker.pending_max.lock() = LogId { term: 1, index: 5 };
    worker.pending_replies.lock().push(reply_tx);

    worker.run_until_caught_up();

    match rx.try_recv().expect("must emit FsyncCompleted") {
        InternalEvent::FsyncCompleted { mark, sent_at: _ } => {
            assert_eq!(mark, LogId { term: 1, index: 5 });
        }
        other => panic!("expected FsyncCompleted, got {other:?}"),
    }
    assert!(
        reply_rx.try_recv().expect("reply must have been answered").is_ok(),
        "a matching generation must resolve replies as Ok"
    );
}

/// Multiple queued `submit()`s are coalesced into one physical `flush()` call.
#[test]
fn test_run_until_caught_up_coalesces_queued_submits_into_one_flush() {
    let (storage, flush_call_count) = MockStorageEngine::with_flush_counter(
        "run_until_caught_up_coalesces_queued_submits_into_one_flush".into(),
    );
    let worker = minimal_worker(Arc::new(storage));

    let (tx1, mut rx1) = oneshot::channel::<Result<()>>();
    let (tx2, mut rx2) = oneshot::channel::<Result<()>>();
    worker.inflight.store(true, Ordering::Release);
    *worker.pending_max.lock() = LogId { term: 1, index: 10 };
    worker.pending_replies.lock().extend([tx1, tx2]);

    worker.run_until_caught_up();

    assert_eq!(
        flush_call_count.load(Ordering::Acquire),
        1,
        "two submits must share one flush()"
    );
    assert!(
        rx1.try_recv().expect("tx1 answered").is_ok(),
        "tx1 must resolve Ok"
    );
    assert!(
        rx2.try_recv().expect("tx2 answered").is_ok(),
        "tx2 must resolve Ok"
    );
}

/// Term-first ordering: a newer term's mark wins over an older term's higher
/// index, so a stale pre-truncation batch can't swallow the valid tail.
#[test]
fn test_submit_term_first_keeps_valid_mark_over_stale_higher_index() {
    let (storage, _flush_call_count) = MockStorageEngine::with_flush_counter(
        "submit_term_first_keeps_valid_mark_over_stale_higher_index".into(),
    );
    let (tx, mut rx) = mpsc::unbounded_channel();
    let worker = Arc::new(FsyncWorker::new(
        1,
        Arc::new(storage),
        Arc::new(AtomicBool::new(false)),
        Some(tx),
    ));

    worker.inflight.store(true, Ordering::Release);
    worker.submit(LogId { term: 1, index: 10 }, vec![]); // stale pre-truncation
    worker.submit(LogId { term: 2, index: 2 }, vec![]); // valid post-truncation

    assert_eq!(
        *worker.pending_max.lock(),
        LogId { term: 2, index: 2 },
        "term-first: the newer-term mark must win over the stale higher index"
    );

    worker.run_until_caught_up();

    match rx.try_recv().expect("must emit FsyncCompleted") {
        InternalEvent::FsyncCompleted { mark, sent_at: _ } => {
            assert_eq!(
                mark,
                LogId { term: 2, index: 2 },
                "must report the valid tail"
            );
        }
        other => panic!("expected FsyncCompleted, got {other:?}"),
    }
}

/// A mark submitted after a truncation must be reported, even when the round that picks it
/// up read `generation` before that truncation.
///
/// Scenario: a follower replaces a conflicting tail. The fsync worker starts a round and reads
/// `generation`. Before it takes `pending_max`, the Raft task truncates (bumping `generation`),
/// writes the replacement entries and submits their mark. The worker then takes that mark and
/// fsyncs it: the replacement is on disk. Whether the mark is still valid is decided by
/// `RaftLogCore::try_advance_durable_index`, not by the worker, so the worker must report
/// `FsyncCompleted`. If it drops the report, nothing else reports it: with no later write the
/// follower's durable index never reaches the replacement.
///
/// The test holds the `pending_max` lock so the worker stops between reading `generation` and
/// taking the mark. A short sleep lets the worker reach that point; if it has not, the worker
/// reads the bumped `generation` and the test passes without exercising the race. It can pass
/// falsely, never fail falsely.
#[test]
fn test_run_until_caught_up_truncation_between_generation_read_and_take_still_reports_completion()
{
    let (storage, _flush_call_count) = MockStorageEngine::with_flush_counter(
        "run_until_caught_up_truncation_between_generation_read_and_take".into(),
    );
    let (tx, mut rx) = mpsc::unbounded_channel();
    let worker = Arc::new(FsyncWorker::new(
        1,
        Arc::new(storage),
        Arc::new(AtomicBool::new(false)),
        Some(tx),
    ));
    worker.inflight.store(true, Ordering::Release);

    // Stop the worker after it reads `generation`, before it takes the mark.
    let mut pending = worker.pending_max.lock();
    let runner = {
        let worker = Arc::clone(&worker);
        std::thread::spawn(move || worker.run_until_caught_up())
    };
    std::thread::sleep(std::time::Duration::from_millis(100));

    // The Raft task truncates, writes the replacement, and submits its mark.
    worker.bump_generation();
    *pending = LogId { term: 2, index: 4 };
    drop(pending);

    runner.join().expect("worker thread must not panic");

    match rx.try_recv() {
        Ok(InternalEvent::FsyncCompleted { mark, sent_at: _ }) => assert_eq!(
            mark,
            LogId { term: 2, index: 4 },
            "must report the replacement's mark"
        ),
        other => panic!(
            "the replacement was fsynced, so FsyncCompleted must be sent; got {other:?}"
        ),
    }
}
