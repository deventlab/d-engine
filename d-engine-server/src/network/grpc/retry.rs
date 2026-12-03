//! Retry for outbound gRPC calls, and the rule that decides whether a call reached the peer.
//!
//! One rule serves both purposes: a call is retried only while the peer is unreachable, and
//! only an unreachable outcome counts against the peer's health. A peer that answers, even
//! with a refusal, is reachable, and asking again would get the same answer.

use std::future::Future;
use std::time::Duration;

use d_engine_core::BackoffPolicy;
use tonic::Code;
use tonic::Status;
use tracing::debug;

/// True when `status` means the call did not reach a live peer: the connection failed
/// (`Unavailable`) or no answer came back in time (`DeadlineExceeded`). Any other status is
/// the peer's own answer, such as a refusal.
pub(crate) fn is_unreachable(status: &Status) -> bool {
    matches!(status.code(), Code::Unavailable | Code::DeadlineExceeded)
}

/// Runs `call` until it succeeds, the peer answers with an error, or `policy.max_retries`
/// attempts have been made (at least one). Each attempt may take at most `policy.timeout_ms`;
/// one that takes longer ends as `DeadlineExceeded`. Before each retry it waits, starting at
/// `policy.base_delay_ms` and doubling up to `policy.max_delay_ms`.
///
/// Returns the last outcome unchanged, so the caller can tell a refusal from an unreachable
/// peer.
pub(crate) async fn call_with_retry<F, Fut, T>(
    name: &'static str,
    policy: BackoffPolicy,
    mut call: F,
) -> Result<T, Status>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, Status>>,
{
    let timeout = Duration::from_millis(policy.timeout_ms);
    let max_delay = Duration::from_millis(policy.max_delay_ms);
    let mut delay = Duration::from_millis(policy.base_delay_ms);
    let attempts = policy.max_retries.max(1);

    let mut attempt = 1;
    loop {
        let outcome = tokio::time::timeout(timeout, call()).await.unwrap_or_else(|_| {
            Err(Status::deadline_exceeded(format!(
                "{name}: no answer within {timeout:?}"
            )))
        });
        match outcome {
            Err(status) if is_unreachable(&status) && attempt < attempts => {
                debug!(name, attempt, %status, ?delay, "peer unreachable, retrying");
                tokio::time::sleep(delay).await;
                delay = (delay * 2).min(max_delay);
                attempt += 1;
            }
            outcome => return outcome,
        }
    }
}
