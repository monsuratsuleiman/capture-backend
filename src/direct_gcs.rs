//! Direct-to-GCS backend with a SeaORM/PostgreSQL metadata index.
//!
//! Gated behind the `direct-gcs` feature. Payloads live in GCS; queryable
//! metadata lives in PostgreSQL. Writes are synchronous (~10-100ms).
//!
//! The `DatabaseConnection` is **injected** (built by the caller, e.g. via the
//! ecosystem `rust-database` factory or [`crate::db::connect`]).

use std::sync::atomic::{AtomicU64, Ordering};

use async_trait::async_trait;
use chrono::Utc;
use google_cloud_storage::client::Client as GcsClient;

use crate::backend::CaptureBackend;
use crate::db::{self, DatabaseConnection};
use crate::metadata::CaptureMetadata;
use crate::storage_index as si;
use crate::types::{
    CaptureError, CaptureQuery, CaptureRef, CaptureResult, CaptureStats, ExecutionCapture,
};

#[derive(Default)]
struct DirectGCSStats {
    total_captured: AtomicU64,
    total_bytes: AtomicU64,
    captures_failed: AtomicU64,
}

pub struct DirectGCSCapture {
    gcs_client: GcsClient,
    gcs_bucket: String,
    gcs_prefix: String,
    db: DatabaseConnection,
    stats: DirectGCSStats,
}

impl DirectGCSCapture {
    /// `db` is injected — build it via the ecosystem `rust-database` factory
    /// (or [`crate::db::connect`] until that is wired in).
    pub async fn new(
        gcs_bucket: String,
        gcs_prefix: String,
        db: DatabaseConnection,
    ) -> CaptureResult<Self> {
        Ok(Self {
            gcs_client: si::build_gcs_client().await?,
            gcs_bucket,
            gcs_prefix,
            db,
            stats: DirectGCSStats::default(),
        })
    }
}

#[async_trait]
impl CaptureBackend for DirectGCSCapture {
    async fn capture(
        &self,
        payload: Vec<u8>,
        metadata: &dyn CaptureMetadata,
    ) -> CaptureResult<String> {
        let execution_id = uuid::Uuid::new_v4().to_string();
        let timestamp = Utc::now();
        let storage_path = si::build_storage_path(&self.gcs_prefix, timestamp, &execution_id);
        let payload_len = payload.len() as u64;

        let capture = ExecutionCapture {
            execution_id: execution_id.clone(),
            timestamp,
            operation_type: metadata.operation_type().to_string(),
            schema_version: metadata.schema_version().to_string(),
            payload,
            metadata: metadata.to_map(),
        };
        let bytes =
            bincode::serialize(&capture).map_err(|e| CaptureError::Serialization(e.to_string()))?;

        // 1. GCS first.
        if let Err(e) =
            si::gcs_upload(&self.gcs_client, &self.gcs_bucket, &storage_path, bytes).await
        {
            self.stats.captures_failed.fetch_add(1, Ordering::Relaxed);
            return Err(e);
        }

        // 2. PostgreSQL index; clean up GCS if it fails.
        if let Err(e) = db::pg_insert_index(&self.db, &capture, &storage_path).await {
            si::gcs_delete(&self.gcs_client, &self.gcs_bucket, &storage_path).await;
            self.stats.captures_failed.fetch_add(1, Ordering::Relaxed);
            return Err(e);
        }

        self.stats.total_captured.fetch_add(1, Ordering::Relaxed);
        self.stats
            .total_bytes
            .fetch_add(payload_len, Ordering::Relaxed);
        Ok(execution_id)
    }

    async fn query(&self, filter: CaptureQuery) -> CaptureResult<Vec<CaptureRef>> {
        db::pg_query(&self.db, &filter).await
    }

    async fn fetch(&self, execution_id: &str) -> CaptureResult<ExecutionCapture> {
        let storage_path = db::pg_lookup_storage_path(&self.db, execution_id)
            .await?
            .ok_or_else(|| CaptureError::NotFound(execution_id.to_string()))?;
        let data = si::gcs_download(&self.gcs_client, &self.gcs_bucket, &storage_path).await?;
        bincode::deserialize(&data).map_err(|e| CaptureError::Serialization(e.to_string()))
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
        Ok(()) // Already persisted on every capture.
    }
}
