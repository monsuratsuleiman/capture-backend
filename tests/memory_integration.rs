//! Integration tests for the Memory backend, including concurrency.

// Integration-test crate: helper fns aren't "tests" to clippy.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::collections::HashMap;
use std::sync::Arc;

use capture::{
    create_capture_backend, CaptureBackendConfig, CaptureError, CaptureMetadata, CaptureQuery,
};

struct Meta {
    op: String,
    id: String,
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
        HashMap::from([("id".to_string(), self.id.clone())])
    }
}

#[tokio::test]
async fn factory_creates_memory_backend() {
    let backend = create_capture_backend(CaptureBackendConfig::Memory {
        max_entries: 10,
        persist_path: None,
    })
    .await
    .unwrap();

    let id = backend
        .capture(
            b"payload".to_vec(),
            &Meta {
                op: "pricing".to_string(),
                id: "AAPL".to_string(),
            },
        )
        .await
        .unwrap();

    let got = backend.fetch(&id).await.unwrap();
    assert_eq!(got.payload, b"payload");
    assert_eq!(got.operation_type, "pricing");
    assert_eq!(got.metadata.get("id"), Some(&"AAPL".to_string()));
}

#[tokio::test]
async fn lru_eviction_keeps_count_bounded() {
    let backend = Arc::new(
        create_capture_backend(CaptureBackendConfig::Memory {
            max_entries: 50,
            persist_path: None,
        })
        .await
        .unwrap(),
    );

    for i in 0..200u32 {
        backend
            .capture(
                i.to_le_bytes().to_vec(),
                &Meta {
                    op: "op".to_string(),
                    id: i.to_string(),
                },
            )
            .await
            .unwrap();
    }

    let all = backend.query(CaptureQuery::default()).await.unwrap();
    assert_eq!(all.len(), 50);
    assert_eq!(backend.stats().total_captured, 200);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_captures_lose_nothing() {
    let backend = Arc::new(
        create_capture_backend(CaptureBackendConfig::Memory {
            max_entries: 10_000,
            persist_path: None,
        })
        .await
        .unwrap(),
    );

    let mut handles = Vec::new();
    for t in 0..8 {
        let b = Arc::clone(&backend);
        handles.push(tokio::spawn(async move {
            for i in 0..100 {
                b.capture(
                    vec![t as u8],
                    &Meta {
                        op: "op".to_string(),
                        id: format!("{t}-{i}"),
                    },
                )
                .await
                .unwrap();
            }
        }));
    }
    for h in handles {
        h.await.unwrap();
    }

    assert_eq!(backend.stats().total_captured, 800);
    let all = backend.query(CaptureQuery::default()).await.unwrap();
    assert_eq!(all.len(), 800);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_read_write_no_deadlock() {
    let backend = Arc::new(
        create_capture_backend(CaptureBackendConfig::Memory {
            max_entries: 10_000,
            persist_path: None,
        })
        .await
        .unwrap(),
    );

    let writer = {
        let b = Arc::clone(&backend);
        tokio::spawn(async move {
            for i in 0..500 {
                b.capture(
                    vec![1],
                    &Meta {
                        op: "op".to_string(),
                        id: i.to_string(),
                    },
                )
                .await
                .unwrap();
            }
        })
    };
    let reader = {
        let b = Arc::clone(&backend);
        tokio::spawn(async move {
            for _ in 0..500 {
                let _ = b.query(CaptureQuery::default()).await.unwrap();
                let _ = b.fetch("does-not-exist").await;
            }
        })
    };

    writer.await.unwrap();
    reader.await.unwrap();
    assert_eq!(backend.stats().total_captured, 500);
}

#[tokio::test]
async fn evicted_capture_is_not_found() {
    let backend = create_capture_backend(CaptureBackendConfig::Memory {
        max_entries: 1,
        persist_path: None,
    })
    .await
    .unwrap();

    let first = backend
        .capture(
            vec![0],
            &Meta {
                op: "op".to_string(),
                id: "a".to_string(),
            },
        )
        .await
        .unwrap();
    backend
        .capture(
            vec![1],
            &Meta {
                op: "op".to_string(),
                id: "b".to_string(),
            },
        )
        .await
        .unwrap();

    assert!(matches!(
        backend.fetch(&first).await,
        Err(CaptureError::NotFound(_))
    ));
}
