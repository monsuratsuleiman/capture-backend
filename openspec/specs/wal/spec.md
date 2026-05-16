# wal Specification

## Purpose

High-performance production backend. Write-Ahead Log for minimal capture latency (~1-5µs). Background upload to GCS with PostgreSQL indexing.

## Context

- **Project:** rust-capture-backend
- **Language:** Rust
- **Depends on:** core spec

## Requirements

### Requirement: Fast capture via WAL

The system SHALL append captures to an in-memory WAL segment for minimal
latency.

> **Implementation note (no `unsafe`):** the original design used a
> memory-mapped file. To keep the crate `unsafe`-free
> (`[lints.rust] unsafe_code = "forbid"`), the active segment is a heap buffer
> instead; it is written to its file only when **sealed** (rotation/`flush()`).
> The hot-path cost is identical (a `copy_from_slice` into `&mut [u8]`, no
> syscall) — see the Durability requirement for the trade.

#### Scenario: Capture latency
- GIVEN WalCapture initialized
- WHEN capture() is called
- THEN write completes in ~1-5 microseconds

#### Scenario: In-memory append (no syscall)
- GIVEN an active WAL segment
- WHEN capture() appends an entry
- THEN the write is to the in-memory segment buffer (no syscall; the file is
  written only on seal/rotation)

---

### Requirement: WAL segment format

The system SHALL use a defined binary format for WAL entries.

#### Scenario: Entry format
- GIVEN a capture
- WHEN written to WAL
- THEN format is: [length:4 bytes][crc:4 bytes][data:N bytes]

#### Scenario: CRC validation
- GIVEN a WAL entry
- WHEN read back
- THEN CRC is validated before use

#### Scenario: Corrupted entry
- GIVEN a WAL entry with invalid CRC
- WHEN read during recovery
- THEN entry is skipped (logged as warning)

---

### Requirement: Segment rotation

The system SHALL rotate WAL segments when full.

#### Scenario: Segment full
- GIVEN a segment at capacity (e.g., 64MB)
- WHEN a new capture arrives
- THEN current segment is sealed
- AND new segment is created
- AND capture is written to new segment

#### Scenario: Segment naming
- GIVEN segment rotation
- WHEN new segment created
- THEN filename is `segment_{counter:08}.wal`

---

### Requirement: Background upload

The system SHALL upload sealed segments to GCS asynchronously.

#### Scenario: Sealed segment queued
- GIVEN a sealed segment
- WHEN segment is sealed
- THEN path is sent to upload channel

#### Scenario: Upload process
- GIVEN a sealed segment in upload queue
- WHEN background uploader processes it
- THEN each entry is uploaded to GCS
- AND index row inserted into PostgreSQL
- AND local segment file is deleted

#### Scenario: Upload failure retry
- GIVEN an upload fails
- WHEN retried
- THEN exponential backoff is used
- AND segment is not deleted until successful

---

### Requirement: Pending index for recent captures

The system SHALL maintain an in-memory index for captures not yet uploaded.

#### Scenario: Fetch recent capture
- GIVEN a capture in active or sealed segment (not yet uploaded)
- WHEN fetch() is called
- THEN capture is returned from pending_index

#### Scenario: Fetch uploaded capture
- GIVEN a capture that has been uploaded
- WHEN fetch() is called
- THEN PostgreSQL is queried → GCS is fetched

#### Scenario: Pending removed after upload
- GIVEN a capture in pending_index
- WHEN upload completes
- THEN entry is removed from pending_index

---

### Requirement: Recovery on startup

The system SHALL recover from existing **sealed** WAL segment files on startup.

#### Scenario: Existing segments
- GIVEN the WAL directory contains sealed segment files from a previous run
  (written on rotation/flush before the process exited)
- WHEN WalCapture::new() is called
- THEN existing segment files are queued for upload
- AND a new in-memory segment is created for writes

#### Scenario: Partial / corrupt segment file
- GIVEN a sealed segment file with a truncated trailing entry or a bad-CRC
  entry (e.g. crash mid-write of the file)
- WHEN recovered
- THEN valid entries are processed
- AND the truncated tail / bad-CRC entries are skipped

---

### Requirement: Durability boundary

The system SHALL persist sealed segments but MAY lose the un-sealed active
segment on a hard process crash.

> Consequence of the no-`unsafe`, in-memory-segment design (vs. a memory-mapped
> file). This is an intentional, documented trade.

#### Scenario: Sealed segment survives a crash
- GIVEN entries in a segment that has been sealed (rotation or `flush()`)
- WHEN the process crashes (panic/SIGKILL/OOM) and restarts
- THEN those entries are on disk and are recovered on startup

#### Scenario: Un-sealed active segment lost on hard crash
- GIVEN entries written to the current active (un-sealed) in-memory segment
- WHEN the process is hard-killed before the next rotation or `flush()`
- THEN those entries (bounded by `segment_size`) are lost
- AND no partial active-segment file is left behind

#### Scenario: Graceful shutdown loses nothing
- GIVEN any captures in the active segment
- WHEN `flush()` is called before exit
- THEN the segment is sealed, persisted, uploaded, and nothing is lost

> Neither this design nor a memory-mapped one survives **power loss** without
> `fsync`/`msync`, which the WAL hot path deliberately never does. The only
> regression vs. mmap is recovery of the in-flight window on a *process* crash.

---

### Requirement: Graceful shutdown

The system SHALL ensure all captures are uploaded on shutdown.

#### Scenario: Flush active segment
- GIVEN active segment with captures
- WHEN flush() is called
- THEN active segment is sealed
- AND uploaded to GCS
- AND method returns after upload completes

#### Scenario: Flush waits for pending
- GIVEN sealed segments in upload queue
- WHEN flush() is called
- THEN method waits for all uploads to complete

---

### Requirement: Query via PostgreSQL

The system SHALL query PostgreSQL for indexed captures.

#### Scenario: Query uploaded captures
- GIVEN captures that have been uploaded and indexed
- WHEN query() is called
- THEN PostgreSQL is queried (same as DirectGCS)

#### Scenario: Query does not include pending
- GIVEN captures in pending_index (not yet uploaded)
- WHEN query() is called
- THEN pending captures are NOT included in results

---

### Requirement: Statistics tracking

The system SHALL track accurate statistics including pending.

#### Scenario: Pending count
- GIVEN 50 captures in pending_index
- WHEN stats() is called
- THEN captures_pending = 50

#### Scenario: Total captured
- GIVEN 100 captures (50 uploaded, 50 pending)
- WHEN stats() is called
- THEN total_captured = 100

---

## Technical Design

### Structure (wal.rs)

```rust
// No memmap2 — segments are heap buffers (crate is `unsafe`-free).
use parking_lot::{Mutex, RwLock};
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::sync::mpsc;

pub struct WalCapture {
    wal_directory: PathBuf,
    segment_size: usize,
    current_segment: Mutex<WalSegment>,
    segment_counter: AtomicU64,
    
    // GCS + PostgreSQL (same as DirectGCS). In the implementation these are
    // grouped into an `Option<Remote>` so the local/bench constructor can omit
    // them; the DB handle is an injected SeaORM DatabaseConnection.
    gcs_client: GcsClient,
    gcs_bucket: String,
    gcs_prefix: String,
    db: DatabaseConnection,   // injected (SeaORM), was sqlx PgPool
    
    // Pending captures not yet uploaded
    pending_index: RwLock<HashMap<String, ExecutionCapture>>,
    
    // Channel to signal uploader
    upload_tx: mpsc::UnboundedSender<PathBuf>,
    
    stats: WalStats,
}

struct WalSegment {
    id: u64,
    path: PathBuf,
    buf: Vec<u8>,   // heap buffer (size = segment_size); written to `path` on seal
    position: usize,
}

struct WalStats {
    total_captured: AtomicU64,
    total_bytes: AtomicU64,
    captures_pending: AtomicU64,
    captures_failed: AtomicU64,
}

impl WalCapture {
    pub async fn new(
        wal_directory: PathBuf,
        segment_size: usize,
        gcs_bucket: String,
        gcs_prefix: String,
        db: DatabaseConnection,   // injected (SeaORM); built by caller
    ) -> CaptureResult<Self>;

    // Local/bench constructor (no GCS/PostgreSQL):
    pub fn new_local(wal_directory: PathBuf, segment_size: usize)
        -> CaptureResult<Self>;
}
```

### WAL Entry Format

```
┌─────────────────────────────────────────────────────────────┐
│  length (4 bytes, little-endian u32)                        │
├─────────────────────────────────────────────────────────────┤
│  crc32 (4 bytes, little-endian u32)                         │
├─────────────────────────────────────────────────────────────┤
│  data (N bytes, bincode-serialized ExecutionCapture)        │
└─────────────────────────────────────────────────────────────┘
```

### Implementation Notes

**new():**
1. Create wal_directory if not exists
2. Create GCS client
3. Accept the injected SeaORM `DatabaseConnection` (caller built it; migration
   already applied by the connection seam — see direct-gcs spec ecosystem note)
4. Scan wal_directory for existing segments
5. Queue existing segments for upload (oldest first)
6. Create new segment for writes
7. Spawn background uploader task
8. Return Self

**capture():**
1. Generate UUID and timestamp
2. Build ExecutionCapture
3. Serialize with bincode
4. Calculate CRC32
5. Lock current_segment
6. If `position + 8 + data.len() > segment_size`:
   - Seal current segment: `std::fs::write(path, &buf[..position])`
     (the only syscall, on the rare rotation path)
   - Send segment path to upload_tx
   - Create new in-memory segment
7. Write to `buf`: [len][crc][data]
8. Advance position
9. Insert into pending_index
10. Update stats (increment captured, pending)
11. Return execution_id

**fetch():**
1. Check pending_index first (read lock)
2. If found → return clone
3. If not → query PostgreSQL for storage_path
4. Download from GCS
5. Return ExecutionCapture

**query():**
1. Query PostgreSQL (same as DirectGCS)
2. Return Vec<CaptureRef>
3. NOTE: Does not include pending captures

**stats():**
1. Read atomics
2. Return CaptureStats

**flush():**
1. Seal current segment
2. Send to upload_tx
3. Wait for all pending uploads to complete
4. Return Ok(())

**Background uploader (spawned in new()):**
```rust
// Implemented as: uploader_task(rx, Option<Remote>, pending_index, stats)
// where Remote bundles gcs_client/bucket/prefix + the SeaORM DatabaseConnection.
async fn uploader_task(
    mut rx: mpsc::UnboundedReceiver<UploadMsg>,   // Segment(path) | Barrier
    remote: Option<Remote>,                       // gcs + db (SeaORM)
    pending_index: Arc<RwLock<HashMap<String, ExecutionCapture>>>,
    stats: Arc<WalStats>,
) {
    while let Some(segment_path) = rx.recv().await {
        // Read segment entries
        // For each entry:
        //   - Upload to GCS
        //   - Insert into PostgreSQL
        //   - Remove from pending_index
        //   - Decrement pending stat
        // Delete segment file
    }
}
```

**Segment creation:** (no filesystem I/O — the file is written only on seal)
```rust
fn create_segment(dir: &Path, id: u64, size: usize) -> WalSegment {
    WalSegment {
        id,
        path: dir.join(format!("segment_{:08}.wal", id)),
        buf: vec![0u8; size],
        position: 0,
    }
}
```

### File Structure (after this spec)

```
capture/
└── src/
    ├── ...existing...
    └── wal.rs           ← WalCapture implementation
```

### Additional Dependencies

```toml
[dependencies]
# Add to existing (google-cloud-storage + sea-orm + sea-orm-migration are
# shared with direct-gcs — see that spec's ecosystem note re: SeaORM).
# No memmap2: in-memory segments keep the crate `unsafe`-free.
crc32fast = "1"
```

### Factory behaviour

Same as direct-gcs: `create_capture_backend` returns
`CaptureError::Unavailable` for `Wal` (a live `DatabaseConnection` cannot come
from deserializable config) and directs the caller to build the connection
(from `config.postgres_url`, via the `rust-database` factory or
`capture::connect_database`) and call `WalCapture::new` directly.

---

## Configuration Example

```toml
[capture]
type = "wal"
wal_directory = "/var/lib/capture/wal"
segment_size = 67108864  # 64MB
gcs_bucket = "my-project-captures"
gcs_prefix = "executions/"
postgres_url = "postgres://user:pass@localhost:5432/captures"
```

---

## Acceptance Criteria

- [x] WalCapture struct implemented
- [x] new() creates WAL directory, GCS client, PgPool
- [x] new() recovers existing segments on startup
- [x] new() spawns background uploader task
- [x] capture() writes to the in-memory segment in ~1-5µs (benchmark test)
- [x] capture() rotates segment when full
- [x] capture() adds to pending_index
- [x] WAL entry format: [len:4][crc:4][data:N]
- [x] CRC validation on read
- [x] fetch() checks pending_index first
- [x] fetch() falls back to PostgreSQL → GCS
- [x] query() uses PostgreSQL (does not include pending)
- [x] Background uploader processes sealed segments
- [x] Uploader removes from pending_index after upload
- [x] Uploader deletes segment file after success
- [x] flush() seals and waits for upload
- [x] stats() includes accurate pending count
- [x] Factory updated to create WalCapture
- [x] Benchmark test for capture latency
- [x] Integration tests with testcontainers
<!-- Verified after SeaORM migration: cargo test --features "wal direct-gcs" (19 unit + Docker-free), then -- --ignored (wal 3/3 + direct-gcs 3/3 against real Postgres + GCS emulator), cargo bench --features wal. -->
<!-- Benchmark `wal_capture_64b`: median 2.18µs — within ~1-5µs target (hot path is DB-free; unchanged by the sqlx→SeaORM swap). -->
<!-- GCS helpers in src/storage_index.rs; Postgres layer in src/db.rs (SeaORM entity/migration + connect() seam = the rust-database swap point). Shared by direct-gcs + wal. -->
<!-- DatabaseConnection is injected via new(); new_local() = no-remote constructor for Docker-free benchmarking; must run inside a Tokio runtime. -->
<!-- Integration tests #[ignore]d (need Docker daemon); run with -- --ignored. fake-gcs-server pinned to a recent tag (etag requirement, see direct-gcs). -->
<!-- No-unsafe rewrite: memmap2 dropped; active segment is a heap Vec<u8>, written to its file only on seal (rotation/flush). [lints.rust] unsafe_code="forbid"; [lints.clippy] unwrap_used/expect_used/panic="deny" (clippy.toml allows in tests; bench + integration helper files carry file-level #![allow]). Durability trade documented in the "Durability boundary" requirement. Bench `wal_capture_64b` post-rewrite: median 2.05µs (1.55–2.78µs) — same as the mmap version (~2.18µs). clippy --all-features --all-targets -- -D warnings: 0. -->
