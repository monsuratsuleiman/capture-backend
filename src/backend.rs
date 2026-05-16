//! The async backend trait all capture implementations satisfy.

use async_trait::async_trait;

use crate::metadata::CaptureMetadata;
use crate::types::{CaptureQuery, CaptureRef, CaptureResult, CaptureStats, ExecutionCapture};

/// Dumb storage contract: store bytes, return bytes. No domain logic.
///
/// Object-safe and `Send + Sync` so it can be used as
/// `Box<dyn CaptureBackend>` across threads.
#[async_trait]
pub trait CaptureBackend: Send + Sync {
    /// Store a payload with its metadata. Returns the execution id.
    async fn capture(
        &self,
        payload: Vec<u8>,
        metadata: &dyn CaptureMetadata,
    ) -> CaptureResult<String>;

    /// Return lightweight refs (no payload) matching the filter.
    async fn query(&self, filter: CaptureQuery) -> CaptureResult<Vec<CaptureRef>>;

    /// Fetch a full capture (including payload) by execution id.
    async fn fetch(&self, execution_id: &str) -> CaptureResult<ExecutionCapture>;

    /// Snapshot of runtime statistics.
    fn stats(&self) -> CaptureStats;

    /// Flush any pending captures (e.g. before shutdown).
    async fn flush(&self) -> CaptureResult<()>;
}
