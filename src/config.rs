//! Tagged configuration enum, deserializable from a `[capture]` TOML section.

use std::path::PathBuf;

use serde::Deserialize;

/// Backend selection + parameters. Defaults to [`CaptureBackendConfig::Noop`]
/// so capture is disabled unless explicitly configured.
#[derive(Debug, Clone, Deserialize, Default)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum CaptureBackendConfig {
    #[default]
    Noop,
    Memory {
        max_entries: usize,
        persist_path: Option<PathBuf>,
    },
    DirectGcs {
        gcs_bucket: String,
        gcs_prefix: String,
        postgres_url: String,
    },
    Wal {
        wal_directory: PathBuf,
        segment_size: usize,
        gcs_bucket: String,
        gcs_prefix: String,
        postgres_url: String,
    },
}
