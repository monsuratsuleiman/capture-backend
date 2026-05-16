//! Integration tests for the WAL backend.
//!
//! Requires a running Docker daemon (PostgreSQL + `fsouza/fake-gcs-server`).
//! `#[ignore]`d by default; run with:
//!
//!   cargo test --features wal --test wal_integration -- --ignored
//!
//! Only compiles with the `wal` feature (enforced via `required-features`).

// Integration-test crate: helper fns aren't "tests" to clippy.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::collections::HashMap;

use capture::{
    connect_database, CaptureBackend, CaptureMetadata, CaptureQuery, ExecutionCapture, WalCapture,
};
use testcontainers::core::WaitFor;
use testcontainers::{clients::Cli, GenericImage};
use testcontainers_modules::postgres::Postgres as PgImage;

struct Meta {
    op: String,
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
        HashMap::from([("k".to_string(), "v".to_string())])
    }
}

struct Env<'a> {
    pg_url: String,
    _pg: testcontainers::Container<'a, PgImage>,
    _gcs: testcontainers::Container<'a, GenericImage>,
}

async fn boot(docker: &Cli) -> Env<'_> {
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
    let endpoint = format!("http://127.0.0.1:{}", gcs.get_host_port_ipv4(4443));
    std::env::set_var("STORAGE_EMULATOR_HOST", &endpoint);

    reqwest::Client::new()
        .post(format!("{endpoint}/storage/v1/b"))
        .json(&serde_json::json!({ "name": "wal-bucket" }))
        .send()
        .await
        .expect("create bucket");

    Env {
        pg_url,
        _pg: pg,
        _gcs: gcs,
    }
}

fn tmp_dir() -> std::path::PathBuf {
    let d = std::env::temp_dir().join(format!(
        "wal-it-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&d).unwrap();
    d
}

/// Hand-craft a sealed segment file (`[len:4][crc:4][data:N]` per entry),
/// simulating a previous run that sealed to disk but crashed before the
/// uploader finished.
fn write_sealed_segment(path: &std::path::Path, caps: &[ExecutionCapture]) {
    let mut buf = Vec::new();
    for c in caps {
        let data = bincode::serialize(c).unwrap();
        buf.extend_from_slice(&(data.len() as u32).to_le_bytes());
        buf.extend_from_slice(&crc32fast::hash(&data).to_le_bytes());
        buf.extend_from_slice(&data);
    }
    std::fs::write(path, &buf).unwrap();
}

#[tokio::test]
#[ignore = "requires a running Docker daemon"]
async fn pending_then_uploaded_roundtrip() {
    let docker = Cli::default();
    let env = boot(&docker).await;
    let dir = tmp_dir();

    let wal = WalCapture::new(
        dir.clone(),
        1 << 16,
        "wal-bucket".into(),
        "wal/".into(),
        connect_database(&env.pg_url).await.unwrap(),
    )
    .await
    .unwrap();

    let id = wal
        .capture(
            b"wal-payload".to_vec(),
            &Meta {
                op: "pricing".into(),
            },
        )
        .await
        .unwrap();

    // Before flush: served from pending; not yet queryable.
    let got = wal.fetch(&id).await.unwrap();
    assert_eq!(got.payload, b"wal-payload");
    assert_eq!(wal.stats().captures_pending, 1);
    let q = wal
        .query(CaptureQuery {
            operation_type: Some("pricing".into()),
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(q.is_empty(), "pending must not appear in query()");

    // Flush: seal + upload + index, wait for completion.
    wal.flush().await.unwrap();
    assert_eq!(wal.stats().captures_pending, 0);

    // Now served from PostgreSQL → GCS, and queryable.
    let got2 = wal.fetch(&id).await.unwrap();
    assert_eq!(got2.payload, b"wal-payload");
    let q2 = wal
        .query(CaptureQuery {
            operation_type: Some("pricing".into()),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(q2.len(), 1);
    assert_eq!(q2[0].execution_id, id);

    std::fs::remove_dir_all(&dir).ok();
}

#[tokio::test]
#[ignore = "requires a running Docker daemon"]
async fn recovers_existing_segments_on_startup() {
    let docker = Cli::default();
    let env = boot(&docker).await;
    let dir = tmp_dir();

    // Simulate a previous run that sealed a segment to disk but crashed
    // before the uploader finished (with the in-memory design, only *sealed*
    // segments are on disk — an un-sealed active segment would be lost).
    let cap = ExecutionCapture {
        execution_id: "recover-1".to_string(),
        timestamp: chrono::Utc::now(),
        operation_type: "risk".to_string(),
        version: capture::Version {
            lib_version: "1.0".to_string(),
            orchestrator_version: "1.0".to_string(),
        },
        payload: b"recover-me".to_vec(),
        metadata: HashMap::from([("k".to_string(), "v".to_string())]),
    };
    write_sealed_segment(&dir.join("segment_00000000.wal"), &[cap]);

    // New instance recovers + uploads the orphaned sealed segment.
    let wal = WalCapture::new(
        dir.clone(),
        1 << 16,
        "wal-bucket".into(),
        "wal/".into(),
        connect_database(&env.pg_url).await.unwrap(),
    )
    .await
    .unwrap();
    // Barrier flush waits for the recovered segment (queued before barrier).
    wal.flush().await.unwrap();

    let got = wal.fetch("recover-1").await.unwrap();
    assert_eq!(got.payload, b"recover-me");
    let q = wal
        .query(CaptureQuery {
            operation_type: Some("risk".into()),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(q.len(), 1);
    assert_eq!(q[0].execution_id, "recover-1");

    std::fs::remove_dir_all(&dir).ok();
}

#[tokio::test]
#[ignore = "requires a running Docker daemon"]
async fn segment_rotation_uploads_all() {
    let docker = Cli::default();
    let env = boot(&docker).await;
    let dir = tmp_dir();

    // Small segments → many rotations across 30 captures.
    let wal = WalCapture::new(
        dir.clone(),
        512,
        "wal-bucket".into(),
        "wal/".into(),
        connect_database(&env.pg_url).await.unwrap(),
    )
    .await
    .unwrap();

    let mut ids = Vec::new();
    for _ in 0..30 {
        ids.push(
            wal.capture(vec![9u8; 40], &Meta { op: "op".into() })
                .await
                .unwrap(),
        );
    }
    wal.flush().await.unwrap();

    assert_eq!(wal.stats().total_captured, 30);
    assert_eq!(wal.stats().captures_pending, 0);
    let all = wal.query(CaptureQuery::default()).await.unwrap();
    assert_eq!(all.len(), 30);
    for id in ids {
        assert!(wal.fetch(&id).await.is_ok());
    }

    std::fs::remove_dir_all(&dir).ok();
}
