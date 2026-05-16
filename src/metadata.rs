//! Domain-specific metadata extraction trait.

use std::collections::HashMap;

use crate::types::Version;

/// Implemented by domain types to expose search/index metadata to the capture
/// system without coupling the backend to any domain logic.
///
/// Object-safe: usable as `&dyn CaptureMetadata`.
pub trait CaptureMetadata: Send + Sync {
    /// Logical operation category (e.g. `"pricing"`).
    fn operation_type(&self) -> &str;

    /// Versions of the components that produced this capture (lib +
    /// orchestrator). Returned by value.
    fn version(&self) -> Version;

    /// Flattened key/value metadata used to build the query index.
    fn to_map(&self) -> HashMap<String, String>;
}
