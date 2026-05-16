//! Builds a [`CaptureBackend`] from a [`CaptureBackendConfig`].

use crate::backend::CaptureBackend;
use crate::config::CaptureBackendConfig;
use crate::memory::MemoryCapture;
use crate::noop::NoopCapture;
use crate::types::{CaptureError, CaptureResult};

/// Create a backend from `config`.
///
/// `Noop` and `Memory` are fully self-constructing. `DirectGcs`/`Wal` need an
/// injected `sea_orm::DatabaseConnection` (built by the caller, e.g. via the
/// ecosystem `rust-database` factory or [`crate::db::connect`]) — a live
/// connection cannot come from deserializable config — so this returns
/// `Unavailable` for them, pointing at the db-injecting constructors
/// `DirectGCSCapture::new` / `WalCapture::new`. Use `config.postgres_url` as
/// the input to that factory.
pub async fn create_capture_backend(
    config: CaptureBackendConfig,
) -> CaptureResult<Box<dyn CaptureBackend>> {
    match config {
        CaptureBackendConfig::Noop => Ok(Box::new(NoopCapture::new())),
        CaptureBackendConfig::Memory {
            max_entries,
            persist_path,
        } => Ok(Box::new(MemoryCapture::new(max_entries, persist_path)?)),
        CaptureBackendConfig::DirectGcs { .. } => Err(CaptureError::Unavailable(
            "DirectGcs needs an injected DatabaseConnection: build one (rust-database \
             factory or capture::connect_database) and call DirectGCSCapture::new"
                .to_string(),
        )),
        CaptureBackendConfig::Wal { .. } => Err(CaptureError::Unavailable(
            "Wal needs an injected DatabaseConnection: build one (rust-database \
             factory or capture::connect_database) and call WalCapture::new"
                .to_string(),
        )),
    }
}
