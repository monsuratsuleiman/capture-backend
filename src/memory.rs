//! In-memory backend for development and testing. Optional file persistence.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use async_trait::async_trait;
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};

use crate::backend::CaptureBackend;
use crate::metadata::CaptureMetadata;
use crate::types::{
    CaptureError, CaptureQuery, CaptureRef, CaptureResult, CaptureStats, ExecutionCapture,
};

/// On-disk form: preserves both the captures and their LRU order so eviction
/// stays correct across restarts.
#[derive(Serialize, Deserialize, Default)]
struct Persisted {
    order: Vec<String>,
    captures: HashMap<String, ExecutionCapture>,
}

#[derive(Default)]
struct MemoryCaptureStats {
    total_captured: AtomicU64,
    total_bytes: AtomicU64,
    captures_failed: AtomicU64,
}

/// In-memory `CaptureBackend`. Thread-safe via `parking_lot::RwLock`, with LRU
/// eviction at `max_entries` and optional bincode persistence to `persist_path`.
pub struct MemoryCapture {
    captures: RwLock<HashMap<String, ExecutionCapture>>,
    order: RwLock<Vec<String>>, // oldest first
    max_entries: usize,
    persist_path: Option<PathBuf>,
    stats: MemoryCaptureStats,
}

impl MemoryCapture {
    /// Create a backend. If `persist_path` exists, captures are loaded from it;
    /// a missing or corrupted file starts empty (a warning is logged).
    pub fn new(max_entries: usize, persist_path: Option<PathBuf>) -> CaptureResult<Self> {
        let loaded = match &persist_path {
            Some(path) if path.exists() => Self::load(path),
            _ => Persisted::default(),
        };

        let total_bytes: u64 = loaded
            .captures
            .values()
            .map(|c| c.payload.len() as u64)
            .sum();
        let stats = MemoryCaptureStats {
            total_captured: AtomicU64::new(loaded.captures.len() as u64),
            total_bytes: AtomicU64::new(total_bytes),
            captures_failed: AtomicU64::new(0),
        };

        Ok(Self {
            captures: RwLock::new(loaded.captures),
            order: RwLock::new(loaded.order),
            max_entries,
            persist_path,
            stats,
        })
    }

    /// Load persisted state, returning an empty set on any error (corrupt file,
    /// read failure) rather than failing construction.
    fn load(path: &Path) -> Persisted {
        match std::fs::read(path) {
            Ok(bytes) => match bincode::deserialize::<Persisted>(&bytes) {
                Ok(p) => p,
                Err(e) => {
                    eprintln!(
                        "warning: MemoryCapture persist file {} is corrupted ({e}); starting empty",
                        path.display()
                    );
                    Persisted::default()
                }
            },
            Err(e) => {
                eprintln!(
                    "warning: MemoryCapture could not read persist file {} ({e}); starting empty",
                    path.display()
                );
                Persisted::default()
            }
        }
    }
}

#[async_trait]
impl CaptureBackend for MemoryCapture {
    async fn capture(
        &self,
        payload: Vec<u8>,
        metadata: &dyn CaptureMetadata,
    ) -> CaptureResult<String> {
        if self.max_entries == 0 {
            // Nothing can be retained; still hand back an id.
            self.stats.total_captured.fetch_add(1, Ordering::Relaxed);
            return Ok(uuid::Uuid::new_v4().to_string());
        }

        let execution_id = uuid::Uuid::new_v4().to_string();
        let payload_len = payload.len() as u64;
        let capture = ExecutionCapture {
            execution_id: execution_id.clone(),
            timestamp: chrono::Utc::now(),
            operation_type: metadata.operation_type().to_string(),
            version: metadata.version(),
            payload,
            metadata: metadata.to_map(),
        };

        // Always lock captures before order to keep a consistent ordering and
        // avoid deadlocks with concurrent callers.
        {
            let mut captures = self.captures.write();
            let mut order = self.order.write();

            while captures.len() >= self.max_entries {
                if order.is_empty() {
                    break;
                }
                let oldest = order.remove(0);
                captures.remove(&oldest);
            }

            captures.insert(execution_id.clone(), capture);
            order.push(execution_id.clone());
        }

        self.stats.total_captured.fetch_add(1, Ordering::Relaxed);
        self.stats
            .total_bytes
            .fetch_add(payload_len, Ordering::Relaxed);

        Ok(execution_id)
    }

    async fn query(&self, filter: CaptureQuery) -> CaptureResult<Vec<CaptureRef>> {
        let captures = self.captures.read();
        let mut results: Vec<CaptureRef> = captures
            .values()
            .filter(|c| {
                filter
                    .execution_id
                    .as_ref()
                    .is_none_or(|id| *id == c.execution_id)
                    && filter
                        .operation_type
                        .as_ref()
                        .is_none_or(|op| *op == c.operation_type)
                    && filter.from_timestamp.is_none_or(|from| c.timestamp >= from)
                    && filter.to_timestamp.is_none_or(|to| c.timestamp <= to)
                    && filter
                        .lib_version
                        .as_ref()
                        .is_none_or(|lv| *lv == c.version.lib_version)
                    && filter
                        .orchestrator_version
                        .as_ref()
                        .is_none_or(|ov| *ov == c.version.orchestrator_version)
                    && filter
                        .metadata_filters
                        .iter()
                        .all(|(k, v)| c.metadata.get(k) == Some(v))
            })
            .map(|c| CaptureRef {
                execution_id: c.execution_id.clone(),
                timestamp: c.timestamp,
                operation_type: c.operation_type.clone(),
                version: c.version.clone(),
                metadata: c.metadata.clone(),
            })
            .collect();

        if let Some(limit) = filter.limit {
            results.truncate(limit);
        }
        Ok(results)
    }

    async fn fetch(&self, execution_id: &str) -> CaptureResult<ExecutionCapture> {
        self.captures
            .read()
            .get(execution_id)
            .cloned()
            .ok_or_else(|| CaptureError::NotFound(execution_id.to_string()))
    }

    fn stats(&self) -> CaptureStats {
        CaptureStats {
            total_captured: self.stats.total_captured.load(Ordering::Relaxed),
            total_bytes: self.stats.total_bytes.load(Ordering::Relaxed),
            captures_pending: 0,
            captures_failed: self.stats.captures_failed.load(Ordering::Relaxed),
        }
    }

    async fn flush(&self) -> CaptureResult<()> {
        let Some(path) = &self.persist_path else {
            return Ok(());
        };

        let snapshot = {
            let captures = self.captures.read();
            let order = self.order.read();
            Persisted {
                order: order.clone(),
                captures: captures.clone(),
            }
        };

        let bytes = bincode::serialize(&snapshot)
            .map_err(|e| CaptureError::Serialization(e.to_string()))?;

        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent)
                    .map_err(|e| CaptureError::Storage(e.to_string()))?;
            }
        }

        // Atomic: write to a temp file then rename over the target.
        let tmp = path.with_extension("tmp");
        std::fs::write(&tmp, &bytes).map_err(|e| CaptureError::Storage(e.to_string()))?;
        std::fs::rename(&tmp, path).map_err(|e| CaptureError::Storage(e.to_string()))?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Default)]
    struct TestMetadata {
        op: String,
        id: String,
    }

    impl CaptureMetadata for TestMetadata {
        fn operation_type(&self) -> &str {
            if self.op.is_empty() {
                "test"
            } else {
                &self.op
            }
        }
        fn version(&self) -> crate::types::Version {
            crate::types::Version {
                lib_version: "1.0".into(),
                orchestrator_version: "1.0".into(),
            }
        }
        fn to_map(&self) -> HashMap<String, String> {
            HashMap::from([("id".to_string(), self.id.clone())])
        }
    }

    #[tokio::test]
    async fn store_and_fetch_roundtrip() {
        let mem = MemoryCapture::new(100, None).unwrap();
        let id = mem
            .capture(b"hello".to_vec(), &TestMetadata::default())
            .await
            .unwrap();
        let got = mem.fetch(&id).await.unwrap();
        assert_eq!(got.payload, b"hello");
        assert_eq!(got.operation_type, "test");
    }

    #[tokio::test]
    async fn lru_eviction_at_capacity() {
        let mem = MemoryCapture::new(3, None).unwrap();
        let mut ids = Vec::new();
        for _ in 0..3 {
            ids.push(
                mem.capture(vec![0], &TestMetadata::default())
                    .await
                    .unwrap(),
            );
        }
        let new_id = mem
            .capture(vec![1], &TestMetadata::default())
            .await
            .unwrap();

        assert_eq!(mem.captures.read().len(), 3);
        // Oldest evicted, newest present.
        assert!(matches!(
            mem.fetch(&ids[0]).await,
            Err(CaptureError::NotFound(_))
        ));
        assert!(mem.fetch(&new_id).await.is_ok());
    }

    #[tokio::test]
    async fn query_filters_and_limit() {
        let mem = MemoryCapture::new(100, None).unwrap();
        for i in 0..10 {
            let md = TestMetadata {
                op: if i % 2 == 0 { "even" } else { "odd" }.to_string(),
                id: format!("id-{}", i % 3),
            };
            mem.capture(vec![i as u8], &md).await.unwrap();
        }

        let evens = mem
            .query(CaptureQuery {
                operation_type: Some("even".to_string()),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(evens.len(), 5);
        assert!(evens.iter().all(|r| r.operation_type == "even"));

        let limited = mem
            .query(CaptureQuery {
                limit: Some(2),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(limited.len(), 2);

        let by_meta = mem
            .query(CaptureQuery {
                metadata_filters: HashMap::from([("id".to_string(), "id-0".to_string())]),
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(by_meta
            .iter()
            .all(|r| r.metadata.get("id").unwrap() == "id-0"));
    }

    #[tokio::test]
    async fn stats_track_counts_and_bytes() {
        let mem = MemoryCapture::new(100, None).unwrap();
        mem.capture(vec![0; 10], &TestMetadata::default())
            .await
            .unwrap();
        mem.capture(vec![0; 25], &TestMetadata::default())
            .await
            .unwrap();
        let s = mem.stats();
        assert_eq!(s.total_captured, 2);
        assert_eq!(s.total_bytes, 35);
        assert_eq!(s.captures_pending, 0);
    }

    #[tokio::test]
    async fn flush_noop_without_path() {
        let mem = MemoryCapture::new(100, None).unwrap();
        mem.capture(vec![1], &TestMetadata::default())
            .await
            .unwrap();
        mem.flush().await.unwrap();
    }

    #[tokio::test]
    async fn flush_then_reload_roundtrips() {
        let dir = std::env::temp_dir().join(format!("memcap-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("captures.bin");

        let id = {
            let mem = MemoryCapture::new(100, Some(path.clone())).unwrap();
            let id = mem
                .capture(b"persist me".to_vec(), &TestMetadata::default())
                .await
                .unwrap();
            mem.flush().await.unwrap();
            id
        };

        let reloaded = MemoryCapture::new(100, Some(path.clone())).unwrap();
        let got = reloaded.fetch(&id).await.unwrap();
        assert_eq!(got.payload, b"persist me");
        assert_eq!(reloaded.stats().total_captured, 1);

        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn corrupted_file_starts_empty() {
        let dir = std::env::temp_dir().join(format!("memcap-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("captures.bin");
        std::fs::write(&path, b"not valid bincode at all").unwrap();

        let mem = MemoryCapture::new(100, Some(path.clone())).unwrap();
        assert_eq!(mem.stats().total_captured, 0);

        std::fs::remove_dir_all(&dir).ok();
    }
}
