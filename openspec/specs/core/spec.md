# core Specification

## Purpose

Foundation for the capture system. Defines types, traits, configuration, and factory. No backend implementations — just the contracts.

## Context

- **Project:** rust-capture-backend
- **Language:** Rust
- **Crate name:** capture
## Requirements
### Requirement: Core types

The system SHALL define types for captures, queries, refs, stats, errors, and
a structured `Version`.

The system SHALL define `Version { lib_version: String, orchestrator_version:
String }`. Both fields are mandatory (never optional). `Version` SHALL replace
the previous `schema_version` string wherever it appeared; the system SHALL NOT
expose a separate `schema_version` (payload-format compatibility is subsumed by
`lib_version`).

#### Scenario: Version structure
- GIVEN a captured execution
- WHEN its version is recorded
- THEN it carries both lib_version and orchestrator_version as required
  (non-optional) strings
- AND no separate schema_version field exists

#### Scenario: ExecutionCapture structure
- GIVEN a captured execution
- WHEN stored and retrieved
- THEN it contains execution_id, timestamp, operation_type, version, payload,
  and metadata

#### Scenario: CaptureQuery filters
- GIVEN a query with operation_type, timestamp range, and/or version filters
- WHEN passed to query()
- THEN only matching captures are returned
- AND lib_version and orchestrator_version are optional filter selectors
  (absent selector = not filtered on), not nullable stored fields

#### Scenario: CaptureRef lightweight
- GIVEN a query result
- WHEN CaptureRef is returned
- THEN it contains metadata and version but NOT payload

#### Scenario: CaptureError variants
- GIVEN an error condition
- WHEN an error is returned
- THEN it is one of: NotFound, Storage, Index, Serialization, Unavailable

### Requirement: CaptureMetadata trait

The system SHALL define a trait for domain-specific metadata extraction.

The trait SHALL expose the producing versions via `version(&self) -> Version`
(returned by value). The trait SHALL NOT expose `schema_version()`.

#### Scenario: Trait implementation
- GIVEN a domain type (e.g., PricingMetadata)
- WHEN implementing CaptureMetadata
- THEN it provides operation_type(), version(), and to_map()
- AND version() returns a Version with both lib_version and
  orchestrator_version

#### Scenario: Trait is object-safe
- GIVEN CaptureMetadata trait
- WHEN used as &dyn CaptureMetadata
- THEN it compiles and works

### Requirement: CaptureBackend trait

The system SHALL define an async trait for backend implementations.

#### Scenario: Trait methods
- GIVEN CaptureBackend trait
- WHEN implemented
- THEN it provides capture(), query(), fetch(), stats(), flush()

#### Scenario: Trait is object-safe
- GIVEN CaptureBackend trait
- WHEN used as Box<dyn CaptureBackend>
- THEN it compiles and works

#### Scenario: Thread safety
- GIVEN CaptureBackend
- WHEN used across threads
- THEN it is Send + Sync

---

### Requirement: Configuration enum

The system SHALL define a tagged enum for backend configuration.

#### Scenario: Serde deserialization
- GIVEN a TOML file with [capture] section
- WHEN deserialized
- THEN correct CaptureBackendConfig variant is returned

#### Scenario: Memory config
- GIVEN type = "memory"
- WHEN deserialized
- THEN Memory variant with max_entries and persist_path

#### Scenario: Noop config (default)
- GIVEN type = "noop" OR no config provided
- WHEN deserialized
- THEN Noop variant (capture disabled)

#### Scenario: DirectGcs config
- GIVEN type = "direct_gcs"
- WHEN deserialized
- THEN DirectGcs variant with gcs_bucket, gcs_prefix, postgres_url

#### Scenario: Wal config
- GIVEN type = "wal"
- WHEN deserialized
- THEN Wal variant with wal_directory, segment_size, gcs_bucket, gcs_prefix, postgres_url

---

### Requirement: Factory function

The system SHALL provide a factory that creates backends from config.

#### Scenario: Create from config
- GIVEN a CaptureBackendConfig
- WHEN create_capture_backend() is called
- THEN correct backend type is returned as Box<dyn CaptureBackend>

> **Note (post direct-gcs/wal):** the factory fully constructs `Noop` and
> `Memory`. `DirectGcs`/`Wal` require an injected SeaORM `DatabaseConnection`
> (built by the caller via the ecosystem `rust-database` factory or
> `capture::connect_database`) — a live connection cannot come from
> deserializable config — so `create_capture_backend` returns
> `CaptureError::Unavailable` for those, directing callers to
> `DirectGCSCapture::new` / `WalCapture::new`. See the direct-gcs spec.

---

## Technical Design

### Types (types.rs)

```rust
pub struct Version {
    pub lib_version: String,
    pub orchestrator_version: String,
}

pub struct ExecutionCapture {
    pub execution_id: String,
    pub timestamp: DateTime<Utc>,
    pub operation_type: String,
    pub version: Version,
    pub payload: Vec<u8>,
    pub metadata: HashMap<String, String>,
}

pub struct CaptureQuery {
    pub execution_id: Option<String>,
    pub operation_type: Option<String>,
    pub from_timestamp: Option<DateTime<Utc>>,
    pub to_timestamp: Option<DateTime<Utc>>,
    pub lib_version: Option<String>,          // filter selector
    pub orchestrator_version: Option<String>, // filter selector
    pub metadata_filters: HashMap<String, String>,
    pub limit: Option<usize>,
}
// Implement Default

pub struct CaptureRef {
    pub execution_id: String,
    pub timestamp: DateTime<Utc>,
    pub operation_type: String,
    pub version: Version,
    pub metadata: HashMap<String, String>,
}

pub struct CaptureStats {
    pub total_captured: u64,
    pub total_bytes: u64,
    pub captures_pending: u64,
    pub captures_failed: u64,
}
// Implement Default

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
```

### CaptureMetadata Trait (metadata.rs)

```rust
pub trait CaptureMetadata: Send + Sync {
    fn operation_type(&self) -> &str;
    fn version(&self) -> Version;
    fn to_map(&self) -> HashMap<String, String>;
}
```

### CaptureBackend Trait (backend.rs)

```rust
#[async_trait]
pub trait CaptureBackend: Send + Sync {
    async fn capture(
        &self,
        payload: Vec<u8>,
        metadata: &dyn CaptureMetadata,
    ) -> CaptureResult<String>;

    async fn query(&self, filter: CaptureQuery) -> CaptureResult<Vec<CaptureRef>>;

    async fn fetch(&self, execution_id: &str) -> CaptureResult<ExecutionCapture>;

    fn stats(&self) -> CaptureStats;

    async fn flush(&self) -> CaptureResult<()>;
}
```

### Configuration (config.rs)

```rust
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
```

### Factory (factory.rs)

```rust
pub async fn create_capture_backend(
    config: CaptureBackendConfig,
) -> CaptureResult<Box<dyn CaptureBackend>> {
    match config {
        CaptureBackendConfig::Noop => {
            Ok(Box::new(NoopCapture::new()))
        }
        CaptureBackendConfig::Memory { .. } => {
            todo!("Implemented in memory spec")
        }
        CaptureBackendConfig::DirectGcs { .. } => {
            todo!("Implemented in direct-gcs spec")
        }
        CaptureBackendConfig::Wal { .. } => {
            todo!("Implemented in wal spec")
        }
    }
}
```

### NoopCapture (noop.rs)

```rust
pub struct NoopCapture;

impl NoopCapture {
    pub fn new() -> Self {
        Self
    }
}

#[async_trait]
impl CaptureBackend for NoopCapture {
    async fn capture(&self, _payload: Vec<u8>, _metadata: &dyn CaptureMetadata) -> CaptureResult<String> {
        Ok(Uuid::new_v4().to_string())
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
```

### Project Structure (after this spec)

```
capture/
├── Cargo.toml
└── src/
    ├── lib.rs           ← Re-exports
    ├── types.rs         ← ExecutionCapture, CaptureQuery, CaptureRef, CaptureStats, CaptureError
    ├── metadata.rs      ← CaptureMetadata trait
    ├── backend.rs       ← CaptureBackend trait
    ├── config.rs        ← CaptureBackendConfig enum
    ├── factory.rs       ← create_capture_backend (with todo!s for non-noop)
    └── noop.rs          ← NoopCapture (disabled capture)
```

### Dependencies (Cargo.toml)

```toml
[package]
name = "capture"
version = "0.1.0"
edition = "2021"

[dependencies]
tokio = { version = "1", features = ["full"] }
async-trait = "0.1"
thiserror = "1"
uuid = { version = "1", features = ["v4"] }
chrono = { version = "0.4", features = ["serde"] }
serde = { version = "1", features = ["derive"] }
serde_json = "1"
```

---

## Usage

### Domain Metadata Implementation

Each domain implements `CaptureMetadata` for its specific fields:

```rust
use capture::{CaptureMetadata, HashMap};

pub struct PricingMetadata {
    pub instrument_id: String,
    pub book: String,
    pub pricing_model: String,
}

impl CaptureMetadata for PricingMetadata {
    fn operation_type(&self) -> &str {
        "pricing"
    }

    fn version(&self) -> Version {
        Version { lib_version: "1.0".into(), orchestrator_version: "1.0".into() }
    }

    fn to_map(&self) -> HashMap<String, String> {
        HashMap::from([
            ("instrument_id".to_string(), self.instrument_id.clone()),
            ("book".to_string(), self.book.clone()),
            ("pricing_model".to_string(), self.pricing_model.clone()),
        ])
    }
}
```

### Initializing the Backend

```rust
use capture::{CaptureBackendConfig, create_capture_backend};

// From config file
let config: CaptureBackendConfig = toml::from_str(&config_str)?;
let backend = create_capture_backend(config).await?;

// Or default (Noop - capture disabled)
let backend = create_capture_backend(CaptureBackendConfig::default()).await?;
```

### Capturing an Execution

```rust
use capture::CaptureBackend;

// Domain payload (caller serializes)
let payload = PricingPayload {
    request: pricing_request,
    context: data_context,
    result: pricing_result,
};
let payload_bytes = bincode::serialize(&payload)?;

// Metadata for search
let metadata = PricingMetadata {
    instrument_id: "AAPL".to_string(),
    book: "TRADING_1".to_string(),
    pricing_model: "black_scholes".to_string(),
};

// Capture
let execution_id = backend.capture(payload_bytes, &metadata).await?;

// Return execution_id to caller for future replay
```

### Querying Captures

```rust
use capture::CaptureQuery;

// Find all AAPL pricing executions from last hour
let refs = backend.query(CaptureQuery {
    operation_type: Some("pricing".to_string()),
    from_timestamp: Some(Utc::now() - Duration::hours(1)),
    metadata_filters: HashMap::from([
        ("instrument_id".to_string(), "AAPL".to_string()),
    ]),
    limit: Some(100),
    ..Default::default()
}).await?;

// refs contains CaptureRef (metadata only, no payload)
for capture_ref in refs {
    println!("{}: {}", capture_ref.execution_id, capture_ref.timestamp);
}
```

### Fetching for Replay (Caller Responsibility)

```rust
// Fetch the capture
let capture = backend.fetch(&execution_id).await?;

// Deserialize (caller knows the type)
let payload: PricingPayload = bincode::deserialize(&capture.payload)?;

// Replay: re-execute with original context
let replayed_result = pricing_lib.execute(&payload.context)?;

// Compare
if replayed_result == payload.result {
    println!("Replay matched original");
} else {
    println!("Replay diverged!");
}
```

### Graceful Shutdown

```rust
// Flush pending captures before shutdown
backend.flush().await?;
```

---

## Integration Test Example

```rust
#[cfg(test)]
mod integration_tests {
    use super::*;

    #[tokio::test]
    async fn test_capture_and_fetch_roundtrip() {
        // Setup with Memory backend
        let config = CaptureBackendConfig::Memory {
            max_entries: 1000,
            persist_path: None,
        };
        let backend = create_capture_backend(config).await.unwrap();

        // Create test payload
        let payload = b"test payload data".to_vec();
        let metadata = TestMetadata {
            test_id: "test-123".to_string(),
        };

        // Capture
        let execution_id = backend.capture(payload.clone(), &metadata).await.unwrap();

        // Fetch
        let capture = backend.fetch(&execution_id).await.unwrap();

        // Assert roundtrip
        assert_eq!(capture.payload, payload);
        assert_eq!(capture.operation_type, "test");
        assert_eq!(capture.metadata.get("test_id"), Some(&"test-123".to_string()));
    }

    #[tokio::test]
    async fn test_query_filters() {
        let config = CaptureBackendConfig::Memory {
            max_entries: 1000,
            persist_path: None,
        };
        let backend = create_capture_backend(config).await.unwrap();

        // Capture multiple
        for i in 0..10 {
            let metadata = TestMetadata {
                test_id: format!("test-{}", i % 3), // 0, 1, 2, 0, 1, 2, ...
            };
            backend.capture(vec![i as u8], &metadata).await.unwrap();
        }

        // Query filtered
        let refs = backend.query(CaptureQuery {
            metadata_filters: HashMap::from([
                ("test_id".to_string(), "test-0".to_string()),
            ]),
            ..Default::default()
        }).await.unwrap();

        assert_eq!(refs.len(), 4); // 0, 3, 6, 9
    }

    #[tokio::test]
    async fn test_noop_backend_does_nothing() {
        let backend = create_capture_backend(CaptureBackendConfig::Noop).await.unwrap();

        // Capture returns ID but stores nothing
        let execution_id = backend.capture(vec![1, 2, 3], &TestMetadata::default()).await.unwrap();
        assert!(!execution_id.is_empty());

        // Fetch returns NotFound
        let result = backend.fetch(&execution_id).await;
        assert!(matches!(result, Err(CaptureError::NotFound(_))));

        // Query returns empty
        let refs = backend.query(CaptureQuery::default()).await.unwrap();
        assert!(refs.is_empty());
    }

    // Test helper
    #[derive(Default)]
    struct TestMetadata {
        test_id: String,
    }

    impl CaptureMetadata for TestMetadata {
        fn operation_type(&self) -> &str { "test" }
        fn version(&self) -> Version {
            Version { lib_version: "1.0".into(), orchestrator_version: "1.0".into() }
        }
        fn to_map(&self) -> HashMap<String, String> {
            HashMap::from([("test_id".to_string(), self.test_id.clone())])
        }
    }
}
```

---

## Acceptance Criteria

- [x] ExecutionCapture struct defined with all fields
- [x] CaptureQuery struct with Default impl
- [x] CaptureRef struct (no payload)
- [x] CaptureStats struct with Default impl
- [x] CaptureError enum with thiserror
- [x] CaptureResult type alias
- [x] CaptureMetadata trait is object-safe
- [x] CaptureBackend trait is object-safe and Send + Sync
- [x] CaptureBackendConfig deserializes from TOML
- [x] CaptureBackendConfig defaults to Noop
- [x] NoopCapture implemented (returns UUIDs, stores nothing)
- [x] Factory creates NoopCapture for Noop config
- [x] Factory compiles with todo!() for other backends
- [x] lib.rs re-exports public API
- [x] cargo check passes
- [x] Unit tests pass (types + noop)
- [x] Integration test examples included in tests/ or examples/
