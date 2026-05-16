//! No-op backend: capture is disabled. Returns ids but stores nothing.

use async_trait::async_trait;

use crate::backend::CaptureBackend;
use crate::metadata::CaptureMetadata;
use crate::types::{
    CaptureError, CaptureQuery, CaptureRef, CaptureResult, CaptureStats, ExecutionCapture,
};

/// Default backend. `capture()` returns a fresh UUID but persists nothing;
/// `fetch()` always reports `NotFound`; `query()` is always empty.
#[derive(Debug, Default, Clone, Copy)]
pub struct NoopCapture;

impl NoopCapture {
    pub fn new() -> Self {
        Self
    }
}

#[async_trait]
impl CaptureBackend for NoopCapture {
    async fn capture(
        &self,
        _payload: Vec<u8>,
        _metadata: &dyn CaptureMetadata,
    ) -> CaptureResult<String> {
        Ok(uuid::Uuid::new_v4().to_string())
    }

    async fn query(&self, _filter: CaptureQuery) -> CaptureResult<Vec<CaptureRef>> {
        Ok(Vec::new())
    }

    async fn fetch(&self, execution_id: &str) -> CaptureResult<ExecutionCapture> {
        Err(CaptureError::NotFound(execution_id.to_string()))
    }

    fn stats(&self) -> CaptureStats {
        CaptureStats::default()
    }

    async fn flush(&self) -> CaptureResult<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    #[derive(Default)]
    struct TestMetadata;

    impl CaptureMetadata for TestMetadata {
        fn operation_type(&self) -> &str {
            "test"
        }
        fn version(&self) -> crate::types::Version {
            crate::types::Version {
                lib_version: "1.0".into(),
                orchestrator_version: "1.0".into(),
            }
        }
        fn to_map(&self) -> HashMap<String, String> {
            HashMap::new()
        }
    }

    #[tokio::test]
    async fn capture_returns_nonempty_id_but_stores_nothing() {
        let backend = NoopCapture::new();
        let id = backend.capture(vec![1, 2, 3], &TestMetadata).await.unwrap();
        assert!(!id.is_empty());

        let result = backend.fetch(&id).await;
        assert!(matches!(result, Err(CaptureError::NotFound(_))));
    }

    #[tokio::test]
    async fn query_is_empty_and_stats_are_zero() {
        let backend = NoopCapture::new();
        let refs = backend.query(CaptureQuery::default()).await.unwrap();
        assert!(refs.is_empty());
        assert_eq!(backend.stats(), CaptureStats::default());
        backend.flush().await.unwrap();
    }
}
