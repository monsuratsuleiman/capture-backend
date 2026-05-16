//! Generic, domain-agnostic execution capture system for replay.
//!
//! The backend is dumb storage: it stores bytes and returns bytes. Callers
//! own serialization, deserialization, and replay. Capture is disabled by
//! default (Noop) unless explicitly configured.

mod backend;
mod config;
#[cfg(any(feature = "direct-gcs", feature = "wal"))]
mod db;
#[cfg(feature = "direct-gcs")]
mod direct_gcs;
mod factory;
mod memory;
mod metadata;
mod noop;
#[cfg(any(feature = "direct-gcs", feature = "wal"))]
mod storage_index;
mod types;
#[cfg(feature = "wal")]
mod wal;

pub use backend::CaptureBackend;
pub use config::CaptureBackendConfig;
#[cfg(any(feature = "direct-gcs", feature = "wal"))]
pub use db::{connect as connect_database, DatabaseConnection};
#[cfg(feature = "direct-gcs")]
pub use direct_gcs::DirectGCSCapture;
pub use factory::create_capture_backend;
pub use memory::MemoryCapture;
pub use metadata::CaptureMetadata;
pub use noop::NoopCapture;
pub use types::{
    CaptureError, CaptureQuery, CaptureRef, CaptureResult, CaptureStats, ExecutionCapture, Version,
};
#[cfg(feature = "wal")]
pub use wal::WalCapture;

/// Re-exported so domain crates can build metadata maps without depending on
/// `std::collections` import paths directly (matches spec usage examples).
pub use std::collections::HashMap;
