//! A call to a peer is retried only while the peer is unreachable. A peer that answers, even with
//! a refusal, would give the same answer again, so the answer goes back to the caller at once.

use std::sync::Arc;
use std::sync::atomic::AtomicU32;
use std::sync::atomic::Ordering;
use std::time::Duration;

use d_engine_core::BackoffPolicy;
use tokio::time::Instant;
use tonic::Code;
use tonic::Status;

use super::retry::call_with_retry;
use super::retry::is_unreachable;

fn policy(max_retries: usize) -> BackoffPolicy {
    BackoffPolicy {
        max_retries,
        timeout_ms: 100,
        base_delay_ms: 10,
        max_delay_ms: 25,
    }
}

/// A call that answers with `answers[n]` on its n-th attempt (the last answer repeats), and
/// counts its attempts.
fn scripted(
    answers: Vec<Result<u32, Status>>
) -> (
    impl FnMut() -> std::future::Ready<Result<u32, Status>>,
    Arc<AtomicU32>,
) {
    let attempts = Arc::new(AtomicU32::new(0));
    let counter = attempts.clone();
    let call = move || {
        let n = counter.fetch_add(1, Ordering::SeqCst) as usize;
        std::future::ready(answers[n.min(answers.len() - 1)].clone())
    };
    (call, attempts)
}

/// Only a failed connection or a missing answer means the peer was not reached. Every other
/// status is the peer's own answer.
#[test]
fn test_is_unreachable_only_for_unavailable_and_deadline_exceeded() {
    for code in [Code::Unavailable, Code::DeadlineExceeded] {
        assert!(is_unreachable(&Status::new(code, "")), "{code:?}");
    }
    for code in [
        Code::Ok,
        Code::Cancelled,
        Code::Unknown,
        Code::InvalidArgument,
        Code::NotFound,
        Code::AlreadyExists,
        Code::PermissionDenied,
        Code::ResourceExhausted,
        Code::FailedPrecondition,
        Code::Aborted,
        Code::OutOfRange,
        Code::Unimplemented,
        Code::Internal,
        Code::DataLoss,
        Code::Unauthenticated,
    ] {
        assert!(!is_unreachable(&Status::new(code, "")), "{code:?}");
    }
}

/// The peer is still starting: the first two attempts cannot connect, the third gets an answer.
#[tokio::test(start_paused = true)]
async fn test_call_with_retry_retries_an_unreachable_peer_until_it_answers() {
    let (call, attempts) = scripted(vec![
        Err(Status::unavailable("not ready")),
        Err(Status::unavailable("not ready")),
        Ok(7),
    ]);

    let outcome = call_with_retry("test", policy(3), call).await;

    assert_eq!(outcome.unwrap(), 7);
    assert_eq!(attempts.load(Ordering::SeqCst), 3);
}

/// The leader refuses a join because the node already exists. Asking again gets the same
/// refusal, so it is returned after one attempt, with its status intact.
#[tokio::test(start_paused = true)]
async fn test_call_with_retry_returns_a_refusal_without_retrying() {
    let (call, attempts) = scripted(vec![Err(Status::failed_precondition("already exists"))]);

    let outcome = call_with_retry("test", policy(3), call).await;

    let status = outcome.unwrap_err();
    assert_eq!(status.code(), Code::FailedPrecondition);
    assert_eq!(status.message(), "already exists");
    assert_eq!(attempts.load(Ordering::SeqCst), 1);
}

/// The peer stays down. `max_retries` is the total number of attempts; after the last one the
/// unreachable status is returned unchanged.
#[tokio::test(start_paused = true)]
async fn test_call_with_retry_gives_up_after_max_retries_attempts() {
    let (call, attempts) = scripted(vec![Err(Status::unavailable("down"))]);

    let outcome = call_with_retry("test", policy(3), call).await;

    let status = outcome.unwrap_err();
    assert_eq!(status.code(), Code::Unavailable);
    assert_eq!(status.message(), "down");
    assert_eq!(attempts.load(Ordering::SeqCst), 3);
}

/// An attempt that gets no answer within `timeout_ms` ends as `DeadlineExceeded`, which counts
/// as unreachable and is retried.
#[tokio::test(start_paused = true)]
async fn test_call_with_retry_turns_a_slow_attempt_into_deadline_exceeded() {
    let attempts = Arc::new(AtomicU32::new(0));
    let counter = attempts.clone();
    let call = move || {
        counter.fetch_add(1, Ordering::SeqCst);
        async {
            tokio::time::sleep(Duration::from_secs(10)).await;
            Ok::<u32, Status>(7)
        }
    };

    let outcome = call_with_retry("test", policy(2), call).await;

    assert_eq!(outcome.unwrap_err().code(), Code::DeadlineExceeded);
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
}

/// Waits between attempts start at `base_delay_ms` and double up to `max_delay_ms`:
/// 10 + 20 + 25 (capped) = 55 ms across four attempts.
#[tokio::test(start_paused = true)]
async fn test_call_with_retry_doubles_the_delay_up_to_the_cap() {
    let (call, attempts) = scripted(vec![Err(Status::unavailable("down"))]);
    let start = Instant::now();

    let _ = call_with_retry("test", policy(4), call).await;

    assert_eq!(attempts.load(Ordering::SeqCst), 4);
    assert_eq!(start.elapsed(), Duration::from_millis(55));
}

/// A first attempt that succeeds returns at once, without waiting.
#[tokio::test(start_paused = true)]
async fn test_call_with_retry_returns_a_first_success_without_waiting() {
    let (call, attempts) = scripted(vec![Ok(7)]);
    let start = Instant::now();

    let outcome = call_with_retry("test", policy(3), call).await;

    assert_eq!(outcome.unwrap(), 7);
    assert_eq!(attempts.load(Ordering::SeqCst), 1);
    assert_eq!(start.elapsed(), Duration::ZERO);
}

/// Config validation rejects `max_retries = 0`, but a policy built in code can still carry it.
/// The call is still made once rather than never.
#[tokio::test(start_paused = true)]
async fn test_call_with_retry_makes_one_attempt_when_max_retries_is_zero() {
    let (call, attempts) = scripted(vec![Err(Status::unavailable("down"))]);

    let outcome = call_with_retry("test", policy(0), call).await;

    assert_eq!(outcome.unwrap_err().code(), Code::Unavailable);
    assert_eq!(attempts.load(Ordering::SeqCst), 1);
}
