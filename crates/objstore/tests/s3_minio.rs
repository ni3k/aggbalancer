#![cfg(feature = "s3")]

//! Optional live S3/MinIO check.
//!
//! This test is compiled only with `--features s3` and does nothing unless
//! `AGGBALANCER_S3_TEST_ENDPOINT` is set. The bucket must already exist.
//!
//! Required environment for a real run:
//!
//! * `AGGBALANCER_S3_TEST_ENDPOINT` — e.g. `http://127.0.0.1:9000`
//! * `AGGBALANCER_S3_TEST_BUCKET`
//! * `AGGBALANCER_S3_TEST_ACCESS_KEY`
//! * `AGGBALANCER_S3_TEST_SECRET_KEY`
//!
//! Optional: `AGGBALANCER_S3_TEST_REGION` (default `us-east-1`).

use std::sync::Arc;

use aggbalancer_objstore::{S3Config, S3Store, conformance};

fn var(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|value| !value.is_empty())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s3_passes_shared_conformance_when_configured() {
    let Some(endpoint) = var("AGGBALANCER_S3_TEST_ENDPOINT") else {
        return;
    };
    let bucket = std::env::var("AGGBALANCER_S3_TEST_BUCKET")
        .expect("AGGBALANCER_S3_TEST_BUCKET is required with AGGBALANCER_S3_TEST_ENDPOINT");
    let access_key = std::env::var("AGGBALANCER_S3_TEST_ACCESS_KEY")
        .expect("AGGBALANCER_S3_TEST_ACCESS_KEY is required");
    let secret_key = std::env::var("AGGBALANCER_S3_TEST_SECRET_KEY")
        .expect("AGGBALANCER_S3_TEST_SECRET_KEY is required");
    let region =
        std::env::var("AGGBALANCER_S3_TEST_REGION").unwrap_or_else(|_| "us-east-1".to_owned());

    let config = S3Config::new(bucket, region)
        .with_endpoint(endpoint)
        .with_credentials(access_key, secret_key)
        .with_force_path_style(true);
    let store = Arc::new(
        S3Store::connect(config)
            .await
            .expect("connect to the configured S3 endpoint"),
    );

    conformance::run_conformance(Arc::clone(&store))
        .await
        .expect("S3 store must pass the shared conformance suite");
    conformance::run_fault_conformance(store.as_ref())
        .await
        .expect("S3 store must pass the fault conformance suite");
}
