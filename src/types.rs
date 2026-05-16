//! Core data types for the capture system.

use std::collections::HashMap;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Versions of the components that produced a capture. Used by replay tooling
/// to judge whether a stored capture can be deserialized and re-executed.
/// Both fields are mandatory. `lib_version` subsumes payload-format
/// compatibility (a given lib version implies its serialization format), so
/// there is intentionally no separate `schema_version`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Version {
    pub lib_version: String,
    pub orchestrator_version: String,
}

/// A fully captured execution, including its replayable payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutionCapture {
    pub execution_id: String,
    pub timestamp: DateTime<Utc>,
    pub operation_type: String,
    pub version: Version,
    pub payload: Vec<u8>,
    pub metadata: HashMap<String, String>,
}

/// Filters for querying captures. All fields are optional; an empty query
/// (via [`Default`]) matches everything.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct CaptureQuery {
    pub execution_id: Option<String>,
    pub operation_type: Option<String>,
    pub from_timestamp: Option<DateTime<Utc>>,
    pub to_timestamp: Option<DateTime<Utc>>,
    /// Filter selector (apply-or-not), like `operation_type` — not a nullable
    /// stored field.
    pub lib_version: Option<String>,
    /// Filter selector (apply-or-not), like `operation_type` — not a nullable
    /// stored field.
    pub orchestrator_version: Option<String>,
    pub metadata_filters: HashMap<String, String>,
    pub limit: Option<usize>,
}

/// Lightweight reference to a capture returned by queries. Contains metadata
/// but never the payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CaptureRef {
    pub execution_id: String,
    pub timestamp: DateTime<Utc>,
    pub operation_type: String,
    pub version: Version,
    pub metadata: HashMap<String, String>,
}

/// Runtime statistics for a capture backend.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CaptureStats {
    pub total_captured: u64,
    pub total_bytes: u64,
    pub captures_pending: u64,
    pub captures_failed: u64,
}

/// Errors returned by capture backends.
#[derive(Error, Debug)]
pub enum CaptureError {
    #[error("Not found: {0}")]
    NotFound(String),
    #[error("Storage error: {0}")]
    Storage(String),
    #[error("Index error: {0}")]
    Index(String),
    #[error("Serialization error: {0}")]
    Serialization(String),
    #[error("Unavailable: {0}")]
    Unavailable(String),
}

pub type CaptureResult<T> = Result<T, CaptureError>;
