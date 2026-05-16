//! Integration tests for the DirectGCS backend.
//!
//! Requires a running Docker daemon (testcontainers spins up PostgreSQL and a
//! `fsouza/fake-gcs-server` GCS emulator). Marked `#[ignore]` so the default
//! suite stays green where Docker is unavailable; run explicitly with:
//!
//!   cargo test --features direct-gcs -- --ignored
//!
//! These only compile when the `direct-gcs` feature is enabled (enforced via
//! `required-features` in Cargo.toml).

// Integration-test crate: helper fns aren't "tests" to clippy.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::collections::HashMap;

use capture::CaptureBackend;
use capture::{connect_database, CaptureMetadata, CaptureQuery, DirectGCSCapture};
use testcontainers::core::WaitFor;
use testcontainers::{clients::Cli, GenericImage};
use testcontainers_modules::postgres::Postgres as PgImage;

struct Meta {
    op: String,
    instrument: String,
}

impl CaptureMetadata for Meta {
    fn operation_type(&self) -> &str {
        &self.op
    }
    fn version(&self) -> capture::Version {
        capture::Version {
            lib_version: "1.0".into(),
            orchestrator_version: "1.0".into(),
        }
    }
    fn to_map(&self) -> HashMap<String, String> {
        HashMap::from([("instrument_id".to_string(), self.instrument.clone())])
    }
}

/// Boot PostgreSQL + fake-gcs-server, create the bucket, and build a backend.
async fn setup(
    docker: &Cli,
) -> (
    DirectGCSCapture,
    // keep containers alive for the test's lifetime
    testcontainers::Container<'_, PgImage>,
    testcontainers::Container<'_, GenericImage>,
) {
    let pg = docker.run(PgImage::default());
    let pg_port = pg.get_host_port_ipv4(5432);
    let pg_url = format!("postgres://postgres:postgres@127.0.0.1:{pg_port}/postgres");

    let gcs_image = GenericImage::new("fsouza/fake-gcs-server", "latest")
        .with_exposed_port(4443)
        .with_wait_for(WaitFor::message_on_stderr("server started at"))
        .with_entrypoint("/bin/fake-gcs-server");
    let gcs = docker.run((
        gcs_image,
        vec![
            "-scheme".to_string(),
            "http".to_string(),
            "-port".to_string(),
            "4443".to_string(),
        ],
    ));
    let gcs_port = gcs.get_host_port_ipv4(4443);
    let endpoint = format!("http://127.0.0.1:{gcs_port}");
    std::env::set_var("STORAGE_EMULATOR_HOST", &endpoint);

    // Create the bucket via the emulator's REST API.
    let client = reqwest::Client::new();
    client
        .post(format!("{endpoint}/storage/v1/b"))
        .json(&serde_json::json!({ "name": "test-bucket" }))
        .send()
        .await
        .expect("create bucket");

    let db = connect_database(&pg_url).await.expect("db connect");
    let backend = DirectGCSCapture::new("test-bucket".to_string(), "executions/".to_string(), db)
        .await
        .expect("backend init");

    (backend, pg, gcs)
}

#[tokio::test]
#[ignore = "requires a running Docker daemon"]
async fn capture_fetch_roundtrip() {
    let docker = Cli::default();
    let (backend, _pg, _gcs) = setup(&docker).await;

    let id = backend
        .capture(
            b"payload-bytes".to_vec(),
            &Meta {
                op: "pricing".into(),
                instrument: "AAPL".into(),
            },
        )
        .await
        .unwrap();

    let got = backend.fetch(&id).await.unwrap();
    assert_eq!(got.payload, b"payload-bytes");
    assert_eq!(got.operation_type, "pricing");
    assert_eq!(got.metadata.get("instrument_id"), Some(&"AAPL".to_string()));
    assert_eq!(backend.stats().total_captured, 1);
}

#[tokio::test]
#[ignore = "requires a running Docker daemon"]
async fn query_filters_via_sql() {
    let docker = Cli::default();
    let (backend, _pg, _gcs) = setup(&docker).await;

    for i in 0..6 {
        backend
            .capture(
                vec![i],
                &Meta {
                    op: if i % 2 == 0 { "pricing" } else { "risk" }.into(),
                    instrument: if i < 3 { "AAPL" } else { "MSFT" }.into(),
                },
            )
            .await
            .unwrap();
    }

    let pricing = backend
        .query(CaptureQuery {
            operation_type: Some("pricing".into()),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(pricing.len(), 3);
    assert!(pricing.iter().all(|r| r.operation_type == "pricing"));

    let aapl = backend
        .query(CaptureQuery {
            metadata_filters: HashMap::from([("instrument_id".into(), "AAPL".into())]),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(aapl.len(), 3);

    let limited = backend
        .query(CaptureQuery {
            limit: Some(2),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(limited.len(), 2);
}

#[tokio::test]
#[ignore = "requires a running Docker daemon"]
async fn fetch_missing_is_not_found() {
    let docker = Cli::default();
    let (backend, _pg, _gcs) = setup(&docker).await;
    let err = backend.fetch("does-not-exist").await.unwrap_err();
    assert!(matches!(err, capture::CaptureError::NotFound(_)));
}
