use tracing_test::traced_test;

use super::*;
use d_engine_proto::server::election::VoteResponse;

async fn async_ok(
    number: u64
) -> std::result::Result<tonic::Response<VoteResponse>, tonic::Status> {
    sleep(Duration::from_millis(number)).await;
    Ok(tonic::Response::new(VoteResponse {
        term: 1,
        vote_granted: true,
        last_log_index: 0,
        last_log_term: 0,
    }))
}

async fn async_err() -> std::result::Result<tonic::Response<VoteResponse>, tonic::Status> {
    sleep(Duration::from_millis(100)).await;
    Err(tonic::Status::aborted("message"))
}

#[tokio::test]
#[traced_test]
async fn test_rpc_task_with_exponential_backoff() {
    tokio::time::pause();

    // Case 1: when ok task return ok
    let policy = BackoffPolicy {
        max_retries: 3,
        timeout_ms: 100,
        base_delay_ms: 1000,
        max_delay_ms: 3000,
    };

    assert!(
        grpc_task_with_timeout_and_exponential_backoff(
            "test_rpc_task_with_exponential_backoff",
            || async { async_ok(3).await },
            policy,
        )
        .await
        .is_ok()
    );

    // Case 2: when err task return error
    assert!(
        grpc_task_with_timeout_and_exponential_backoff(
            "test_rpc_task_with_exponential_backoff",
            async_err,
            policy
        )
        .await
        .is_err()
    );

    // Case 3: when ok task always failed on timeout error
    let policy = BackoffPolicy {
        max_retries: 3,
        timeout_ms: 1,
        base_delay_ms: 1,
        max_delay_ms: 3,
    };
    assert!(
        grpc_task_with_timeout_and_exponential_backoff(
            "test_rpc_task_with_exponential_backoff",
            || async { async_ok(3).await },
            policy
        )
        .await
        .is_err()
    );
}
