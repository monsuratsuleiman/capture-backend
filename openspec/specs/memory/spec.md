# memory Specification

## Purpose

In-memory backend for development and testing. No external dependencies. Optional file persistence.

## Context

- **Project:** rust-capture-backend
- **Language:** Rust
- **Depends on:** core spec

## Requirements

### Requirement: In-memory storage

The system SHALL store captures in memory using a HashMap.

#### Scenario: Store and fetch
- GIVEN MemoryCapture initialized
- WHEN capture() is called with payload and metadata
- THEN fetch() with returned execution_id returns exact payload

#### Scenario: Multiple captures
- GIVEN MemoryCapture with 100 captures
- WHEN fetch() is called for any execution_id
- THEN correct capture is returned

---

### Requirement: LRU eviction

The system SHALL evict oldest captures when at capacity.

#### Scenario: At capacity
- GIVEN MemoryCapture with max_entries = 100 and 100 captures stored
- WHEN a new capture is stored
- THEN oldest capture is evicted
- AND new capture is stored
- AND total count remains 100

#### Scenario: Evicted capture not found
- GIVEN a capture that was evicted
- WHEN fetch() is called
- THEN NotFound error is returned

---

### Requirement: Query filtering

The system SHALL filter captures by query parameters.

#### Scenario: Filter by operation_type
- GIVEN captures with operation_type "pricing" and "risk"
- WHEN query() with operation_type = "pricing"
- THEN only pricing captures returned

#### Scenario: Filter by timestamp range
- GIVEN captures across multiple days
- WHEN query() with from_timestamp and to_timestamp
- THEN only captures within range returned

#### Scenario: Filter by metadata
- GIVEN captures with various instrument_ids
- WHEN query() with metadata_filters["instrument_id"] = "AAPL"
- THEN only AAPL captures returned

#### Scenario: Query limit
- GIVEN 100 matching captures
- WHEN query() with limit = 10
- THEN only 10 CaptureRefs returned

#### Scenario: Query returns CaptureRef
- GIVEN matching captures
- WHEN query() returns results
- THEN results are CaptureRef (no payload)

---

### Requirement: Statistics tracking

The system SHALL track accurate statistics.

#### Scenario: Capture count
- GIVEN 50 successful captures
- WHEN stats() is called
- THEN total_captured = 50

#### Scenario: Bytes count
- GIVEN captures with various payload sizes
- WHEN stats() is called
- THEN total_bytes = sum of all payload sizes

#### Scenario: Pending always zero
- GIVEN MemoryCapture (synchronous storage)
- WHEN stats() is called
- THEN captures_pending = 0

---

### Requirement: Optional file persistence

The system SHALL optionally persist to file on flush().

#### Scenario: No persist_path
- GIVEN MemoryCapture with persist_path = None
- WHEN flush() is called
- THEN nothing happens (no error)

#### Scenario: With persist_path
- GIVEN MemoryCapture with persist_path = Some("./data/captures.bin")
- WHEN flush() is called
- THEN all captures serialized to file

#### Scenario: Load on startup
- GIVEN persist_path file exists from previous run
- WHEN MemoryCapture::new() is called
- THEN captures loaded from file

#### Scenario: Corrupted file
- GIVEN persist_path file is corrupted
- WHEN MemoryCapture::new() is called
- THEN start with empty storage (log warning, don't fail)

---

### Requirement: Thread safety

The system SHALL be thread-safe.

#### Scenario: Concurrent captures
- GIVEN MemoryCapture shared across threads
- WHEN multiple threads call capture() simultaneously
- THEN all captures stored correctly (no data loss)

#### Scenario: Concurrent read/write
- GIVEN MemoryCapture shared across threads
- WHEN one thread captures while another fetches
- THEN no deadlock or data corruption

---

## Technical Design

### Structure (memory.rs)

```rust
use parking_lot::RwLock;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};

pub struct MemoryCapture {
    captures: RwLock<HashMap<String, ExecutionCapture>>,
    order: RwLock<Vec<String>>,  // For LRU: oldest first
    max_entries: usize,
    persist_path: Option<PathBuf>,
    stats: MemoryCaptureStats,
}

struct MemoryCaptureStats {
    total_captured: AtomicU64,
    total_bytes: AtomicU64,
    captures_failed: AtomicU64,
}

impl MemoryCapture {
    pub fn new(max_entries: usize, persist_path: Option<PathBuf>) -> CaptureResult<Self>;
}
```

### Implementation Notes

**capture():**
1. Generate UUID: `Uuid::new_v4().to_string()`
2. Build ExecutionCapture from payload + metadata
3. Lock captures + order for write
4. If `captures.len() >= max_entries`:
   - Remove oldest from `order[0]`
   - Remove from `captures`
5. Insert into `captures`
6. Push execution_id to `order`
7. Update stats atomically
8. Return execution_id

**fetch():**
1. Lock captures for read
2. Get by execution_id
3. Clone and return, or NotFound

**query():**
1. Lock captures for read
2. Iterate values, filter by:
   - execution_id (if Some)
   - operation_type (if Some)
   - from_timestamp (if Some)
   - to_timestamp (if Some)
   - metadata_filters (all must match)
3. Take limit (if Some)
4. Map to CaptureRef
5. Return Vec

**stats():**
1. Read atomics
2. Return CaptureStats { captures_pending: 0, ... }

**flush():**
1. If persist_path is None, return Ok(())
2. Lock captures for read
3. Serialize HashMap with bincode
4. Write to file atomically (write to .tmp, rename)

**new() loading:**
1. If persist_path exists:
   - Read file
   - Deserialize with bincode
   - Populate captures + order
   - Update stats
2. Handle errors gracefully (log, start empty)

### File Structure (after this spec)

```
capture/
└── src/
    ├── ...existing from core...
    └── memory.rs         ← MemoryCapture implementation
```

### Additional Dependencies

```toml
[dependencies]
# Add to existing
parking_lot = "0.12"
bincode = "1"
```

### Update factory.rs

```rust
CaptureBackendConfig::Memory { max_entries, persist_path } => {
    Ok(Box::new(MemoryCapture::new(max_entries, persist_path)?))
}
```

---

## Acceptance Criteria

- [x] MemoryCapture struct implemented
- [x] capture() generates UUID and stores
- [x] fetch() retrieves exact payload
- [x] LRU eviction works at max_entries
- [x] query() filters by all parameters
- [x] query() respects limit
- [x] query() returns CaptureRef (no payload)
- [x] stats() returns accurate counts
- [x] flush() persists to file if configured
- [x] new() loads from file if exists
- [x] Thread-safe with parking_lot::RwLock
- [x] Factory updated to create MemoryCapture
- [x] Unit tests in src/memory.rs
- [x] Integration tests in tests/memory_integration.rs
- [x] Concurrent access tests pass
