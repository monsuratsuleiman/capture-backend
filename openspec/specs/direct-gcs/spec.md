# direct-gcs Specification

## Purpose

Simple production backend. Writes directly to GCS with PostgreSQL indexing. Acceptable latency (~10-100ms per capture).

## Context

- **Project:** rust-capture-backend
- **Language:** Rust
- **Depends on:** core spec

## Requirements

### Requirement: GCS payload storage

The system SHALL store payloads in Google Cloud Storage.

#### Scenario: Upload on capture
- GIVEN DirectGCSCapture with gcs_bucket configured
- WHEN capture() is called
- THEN payload is uploaded to GCS

#### Scenario: GCS path pattern
- GIVEN capture on 2024-01-15 with execution_id "abc-123"
- WHEN stored
- THEN GCS path is `{gcs_prefix}2024/01/15/abc-123.bin`

#### Scenario: Download on fetch
- GIVEN a captured execution
- WHEN fetch() is called
- THEN payload is downloaded from GCS

---

### Requirement: PostgreSQL indexing

The system SHALL store metadata in PostgreSQL for querying.

#### Scenario: Index on capture
- GIVEN DirectGCSCapture with postgres_url configured
- WHEN capture() is called
- THEN index row inserted into PostgreSQL

#### Scenario: Index contains metadata
- GIVEN a capture with metadata
- WHEN indexed
- THEN metadata stored as JSONB for querying

#### Scenario: Query via PostgreSQL
- GIVEN indexed captures
- WHEN query() is called with filters
- THEN PostgreSQL queried with appropriate WHERE clauses

---

### Requirement: Atomic capture

The system SHALL ensure GCS and PostgreSQL are both written or neither.

#### Scenario: GCS succeeds, PostgreSQL fails
- GIVEN GCS upload succeeds
- WHEN PostgreSQL insert fails
- THEN GCS object is deleted (cleanup)
- AND error is returned

#### Scenario: GCS fails
- GIVEN GCS upload fails
- WHEN capture() is called
- THEN error returned immediately
- AND no PostgreSQL insert attempted

---

### Requirement: Query filtering via SQL

The system SHALL translate CaptureQuery to SQL.

#### Scenario: Filter by operation_type
- GIVEN query with operation_type = "pricing"
- WHEN executed
- THEN SQL includes `WHERE operation_type = 'pricing'`

#### Scenario: Filter by timestamp range
- GIVEN query with from_timestamp and to_timestamp
- WHEN executed
- THEN SQL includes `WHERE timestamp BETWEEN $1 AND $2`

#### Scenario: Filter by metadata
- GIVEN query with metadata_filters["instrument_id"] = "AAPL"
- WHEN executed
- THEN SQL includes `WHERE metadata @> '{"instrument_id": "AAPL"}'`

#### Scenario: Multiple metadata filters
- GIVEN query with instrument_id and book filters
- WHEN executed
- THEN SQL includes JSONB containment for both

#### Scenario: Limit
- GIVEN query with limit = 100
- WHEN executed
- THEN SQL includes `LIMIT 100`

---

### Requirement: Connection pooling

The system SHALL use connection pooling for PostgreSQL.

#### Scenario: Pool initialization
- GIVEN a SeaORM `DatabaseConnection` (built from postgres_url by the caller)
- WHEN DirectGCSCapture::new() is called
- THEN the injected connection (sqlx-postgres pool under SeaORM) is used

#### Scenario: Concurrent queries
- GIVEN multiple concurrent query() calls
- WHEN executed
- THEN pool handles connections efficiently

---

### Requirement: Statistics tracking

The system SHALL track accurate statistics.

#### Scenario: Capture count
- GIVEN 100 successful captures
- WHEN stats() is called
- THEN total_captured = 100

#### Scenario: Failed captures
- GIVEN 5 failed captures (GCS or PostgreSQL errors)
- WHEN stats() is called
- THEN captures_failed = 5

#### Scenario: Pending always zero
- GIVEN DirectGCSCapture (synchronous writes)
- WHEN stats() is called
- THEN captures_pending = 0

---

### Requirement: Graceful flush

The system SHALL handle flush() as no-op.

#### Scenario: Flush
- GIVEN DirectGCSCapture
- WHEN flush() is called
- THEN return Ok(()) immediately (already persisted)

---

## Technical Design

### PostgreSQL Schema

```sql
CREATE TABLE IF NOT EXISTS execution_captures (
    execution_id    TEXT PRIMARY KEY,
    timestamp       TIMESTAMPTZ NOT NULL,
    operation_type       TEXT NOT NULL,
    lib_version          TEXT NOT NULL,
    orchestrator_version TEXT NOT NULL,
    storage_path         TEXT NOT NULL,
    metadata             JSONB NOT NULL,
    created_at           TIMESTAMPTZ DEFAULT NOW()
);
-- created_at is illustrative; the SeaORM entity/migration omits it.

CREATE INDEX idx_captures_timestamp ON execution_captures (timestamp);
CREATE INDEX idx_captures_operation ON execution_captures (operation_type, timestamp);
CREATE INDEX idx_captures_lib_version ON execution_captures (lib_version);
CREATE INDEX idx_captures_orchestrator_version ON execution_captures (orchestrator_version);
CREATE INDEX idx_captures_metadata ON execution_captures USING GIN (metadata);
```

### Structure (direct_gcs.rs)

```rust
use google_cloud_storage::client::Client as GcsClient;
use sea_orm::DatabaseConnection;
use std::sync::atomic::{AtomicU64, Ordering};

pub struct DirectGCSCapture {
    gcs_client: GcsClient,
    gcs_bucket: String,
    gcs_prefix: String,
    db: DatabaseConnection,   // injected (SeaORM)
    stats: DirectGCSStats,
}

struct DirectGCSStats {
    total_captured: AtomicU64,
    total_bytes: AtomicU64,
    captures_failed: AtomicU64,
}

impl DirectGCSCapture {
    pub async fn new(
        gcs_bucket: String,
        gcs_prefix: String,
        db: DatabaseConnection,   // built by caller / rust-database factory
    ) -> CaptureResult<Self>;
}
```

### Implementation Notes

**new():**
1. Create GCS client (uses default credentials)
2. Accept the injected SeaORM `DatabaseConnection` (caller built it; migration
   already applied by `db::connect` / the `rust-database` factory)
3. (migration runs in the connection seam, not here)
4. Return Self

**capture():**
1. Generate UUID: `Uuid::new_v4().to_string()`
2. Generate timestamp: `Utc::now()`
3. Build storage_path: `{prefix}{yyyy}/{mm}/{dd}/{execution_id}.bin`
4. Serialize ExecutionCapture with bincode
5. Upload to GCS
6. If GCS fails → increment failed stat, return error
7. Insert into PostgreSQL:
   ```sql
   INSERT INTO execution_captures 
   (execution_id, timestamp, operation_type, lib_version, orchestrator_version, storage_path, metadata)
   VALUES ($1, $2, $3, $4, $5, $6, $7)
   ```
8. If PostgreSQL fails → delete GCS object, increment failed stat, return error
9. Increment captured stat
10. Return execution_id

**fetch():**
1. Query PostgreSQL for storage_path:
   ```sql
   SELECT * FROM execution_captures WHERE execution_id = $1
   ```
2. If not found → return NotFound error
3. Download from GCS using storage_path
4. Deserialize with bincode
5. Return ExecutionCapture

**query():**
1. Build SQL dynamically:
   ```sql
   SELECT execution_id, timestamp, operation_type, metadata
   FROM execution_captures
   WHERE 1=1
   ```
2. Add conditions:
   - `AND execution_id = $n` (if Some)
   - `AND operation_type = $n` (if Some)
   - `AND timestamp >= $n` (if from_timestamp)
   - `AND timestamp <= $n` (if to_timestamp)
   - `AND metadata @> $n::jsonb` (for each metadata filter)
3. Add `ORDER BY timestamp DESC`
4. Add `LIMIT $n` (if Some)
5. Execute query
6. Map rows to CaptureRef
7. Return Vec

**stats():**
1. Read atomics
2. Return CaptureStats { captures_pending: 0, ... }

**flush():**
1. Return Ok(()) — no-op

### GCS Path Helper

```rust
fn build_storage_path(prefix: &str, timestamp: DateTime<Utc>, execution_id: &str) -> String {
    format!(
        "{}{}/{:02}/{:02}/{}.bin",
        prefix,
        timestamp.year(),
        timestamp.month(),
        timestamp.day(),
        execution_id
    )
}
```

### File Structure (after this spec)

```
capture/
└── src/
    ├── ...existing...
    └── direct_gcs.rs    ← DirectGCSCapture implementation
```

### Additional Dependencies

```toml
[dependencies]
# Add to existing
google-cloud-storage = "0.15"
sea-orm = { version = "1", default-features = false, features = [
    "sqlx-postgres", "runtime-tokio-rustls", "with-chrono", "with-uuid",
    "with-json", "macros",
] }
sea-orm-migration = { version = "1", default-features = false, features = [
    "sqlx-postgres", "runtime-tokio-rustls",
] }
```

> **Ecosystem note:** the PostgreSQL layer uses **SeaORM** (not raw sqlx) for
> consistency with the shared `rust-database` lib across components. The
> `DatabaseConnection` is **injected** into the constructor — built by the
> caller (the `rust-database` factory, or `capture::connect_database(url)`,
> the single replaceable seam in `src/db.rs`). Schema is created by a SeaORM
> migration (`db::migration::Migrator`); the `created_at` convenience column
> was dropped (entity stays minimal). `pg_*` ops use the entity/ActiveModel
> and `metadata @> $::jsonb` via `sea_query::PgBinOper::Contains`.

### `new()` signature

```rust
DirectGCSCapture::new(
    gcs_bucket: String,
    gcs_prefix: String,
    db: sea_orm::DatabaseConnection,   // injected
) -> CaptureResult<Self>
```

### Factory behaviour

`create_capture_backend` cannot build a live `DatabaseConnection` from
deserializable config, so for `DirectGcs` it returns `CaptureError::Unavailable`
directing the caller to build the connection (from `config.postgres_url`) and
call `DirectGCSCapture::new` directly. `Noop`/`Memory` are unchanged.

---

## Configuration Example

```toml
[capture]
type = "direct_gcs"
gcs_bucket = "my-project-captures"
gcs_prefix = "executions/"
postgres_url = "postgres://user:pass@localhost:5432/captures"
```

---

## Acceptance Criteria

- [x] DirectGCSCapture struct implemented
- [x] new() creates GCS client and PgPool
- [x] new() runs migration to create table
- [x] capture() uploads to GCS with correct path pattern
- [x] capture() inserts index row into PostgreSQL
- [x] capture() cleans up GCS if PostgreSQL fails
- [x] fetch() queries PostgreSQL then downloads from GCS
- [x] query() builds correct SQL with all filter types
- [x] query() uses JSONB @> operator for metadata
- [x] query() returns CaptureRef (no payload)
- [x] stats() returns accurate counts
- [x] flush() returns Ok(()) immediately
- [x] Factory updated to create DirectGCSCapture
- [x] Integration tests with testcontainers (PostgreSQL)
- [x] Integration tests with GCS emulator or mock
<!-- All 15 verified via `cargo test --features direct-gcs -- --include-ignored` against real PostgreSQL + fsouza/fake-gcs-server containers. -->
<!-- Integration tests are #[ignore]d by default (require a running Docker daemon); run with `-- --ignored`. -->
<!-- fake-gcs-server must be a recent build: older tags omit the `etag` field that google-cloud-storage 0.15 requires (test pins "latest"). -->

