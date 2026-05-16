//! Core integration tests: noop roundtrip behaviour + config deserialization,
//! plus the Memory-backend examples from the core spec (active now that the
//! `memory` spec is implemented).

// Integration-test crate: helper fns aren't "tests" to clippy.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::collections::HashMap;

use capture::{
    create_capture_backend, CaptureBackendConfig, CaptureError, CaptureMetadata, CaptureQuery,
};

#[derive(Default)]
struct TestMetadata {
    test_id: String,
}

impl CaptureMetadata for TestMetadata {
    fn operation_type(&self) -> &str {
        "test"
    }
    fn version(&self) -> capture::Version {
        capture::Version {
            lib_version: "1.0".into(),
            orchestrator_version: "1.0".into(),
        }
    }
    fn to_map(&self) -> HashMap<String, String> {
        HashMap::from([("test_id".to_string(), self.test_id.clone())])
    }
}

#[tokio::test]
async fn noop_backend_does_nothing() {
    let backend = create_capture_backend(CaptureBackendConfig::Noop)
        .await
        .unwrap();

    let execution_id = backend
        .capture(vec![1, 2, 3], &TestMetadata::default())
        .await
        .unwrap();
    assert!(!execution_id.is_empty());

    let result = backend.fetch(&execution_id).await;
    assert!(matches!(result, Err(CaptureError::NotFound(_))));

    let refs = backend.query(CaptureQuery::default()).await.unwrap();
    assert!(refs.is_empty());
}

#[tokio::test]
async fn default_config_is_noop() {
    let backend = create_capture_backend(CaptureBackendConfig::default())
        .await
        .unwrap();
    let refs = backend.query(CaptureQuery::default()).await.unwrap();
    assert!(refs.is_empty());
}

#[test]
fn config_deserializes_noop_from_toml() {
    let cfg: CaptureBackendConfig = toml::from_str(r#"type = "noop""#).unwrap();
    assert!(matches!(cfg, CaptureBackendConfig::Noop));
}

#[test]
fn config_deserializes_memory_from_toml() {
    let cfg: CaptureBackendConfig =
        toml::from_str("type = \"memory\"\nmax_entries = 1000\n").unwrap();
    match cfg {
        CaptureBackendConfig::Memory {
            max_entries,
            persist_path,
        } => {
            assert_eq!(max_entries, 1000);
            assert!(persist_path.is_none());
        }
        other => panic!("expected Memory, got {other:?}"),
    }
}

#[test]
fn config_deserializes_wal_from_toml() {
    let toml_src = r#"
type = "wal"
wal_directory = "/var/wal"
segment_size = 4096
gcs_bucket = "bucket"
gcs_prefix = "prefix"
postgres_url = "postgres://localhost/db"
"#;
    let cfg: CaptureBackendConfig = toml::from_str(toml_src).unwrap();
    assert!(matches!(cfg, CaptureBackendConfig::Wal { .. }));
}

#[tokio::test]
async fn test_capture_and_fetch_roundtrip() {
    let config = CaptureBackendConfig::Memory {
        max_entries: 1000,
        persist_path: None,
    };
    let backend = create_capture_backend(config).await.unwrap();

    let payload = b"test payload data".to_vec();
    let metadata = TestMetadata {
        test_id: "test-123".to_string(),
    };

    let execution_id = backend.capture(payload.clone(), &metadata).await.unwrap();
    let capture = backend.fetch(&execution_id).await.unwrap();

    assert_eq!(capture.payload, payload);
    assert_eq!(capture.operation_type, "test");
    assert_eq!(
        capture.metadata.get("test_id"),
        Some(&"test-123".to_string())
    );
}

#[tokio::test]
async fn test_query_filters() {
    let config = CaptureBackendConfig::Memory {
        max_entries: 1000,
        persist_path: None,
    };
    let backend = create_capture_backend(config).await.unwrap();

    for i in 0..10u8 {
        let metadata = TestMetadata {
            test_id: format!("test-{}", i % 3),
        };
        backend.capture(vec![i], &metadata).await.unwrap();
    }

    let refs = backend
        .query(CaptureQuery {
            metadata_filters: HashMap::from([("test_id".to_string(), "test-0".to_string())]),
            ..Default::default()
        })
        .await
        .unwrap();

    assert_eq!(refs.len(), 4);
}
