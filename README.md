# capture

Generic, domain-agnostic execution capture system for replay. The backend is
**dumb storage**: it stores bytes and returns bytes — callers own
serialization, deserialization, and replay. Capture is **disabled by default**
(Noop) unless explicitly configured.

## Backends

| Backend     | Feature      | Use case |
|-------------|--------------|----------|
| `Noop`      | _(default)_  | Capture disabled; returns ids, stores nothing |
| `Memory`    | _(default)_  | Dev/testing: in-memory, LRU eviction, optional file persistence |
| `DirectGCS` | `direct-gcs` | Production: payloads in GCS, metadata index in Postgres (~10–100ms) |
| `Wal`       | `wal`        | High-throughput: in-memory WAL (~2µs capture), async upload to GCS+Postgres |

Postgres access uses **SeaORM**; `capture::connect_database` is a replaceable
seam for an external connection factory. The crate is **`unsafe`-free**
(`unsafe_code = "forbid"`); library code never panics
(`unwrap_used`/`expect_used`/`panic` denied).

## Install

```toml
[dependencies]
capture = { path = "." }                       # Noop + Memory
# capture = { path = ".", features = ["wal"] } # or "direct-gcs"
```

## Usage

Implement `CaptureMetadata` for your domain type to expose searchable fields:

```rust
use capture::{CaptureMetadata, HashMap, Version};

struct PricingMeta { instrument_id: String }
impl CaptureMetadata for PricingMeta {
    fn operation_type(&self) -> &str { "pricing" }
    fn version(&self) -> Version {
        Version { lib_version: "1.0".into(), orchestrator_version: "1.0".into() }
    }
    fn to_map(&self) -> HashMap<String, String> {
        HashMap::from([("instrument_id".into(), self.instrument_id.clone())])
    }
}
```

`Noop`/`Memory` come from the config factory:

```rust
use capture::{create_capture_backend, CaptureBackendConfig, CaptureBackend};

let backend = create_capture_backend(CaptureBackendConfig::Memory {
    max_entries: 1000,
    persist_path: None,
}).await?;

let id = backend.capture(payload_bytes, &PricingMeta { instrument_id: "AAPL".into() }).await?;
let refs = backend.query(capture::CaptureQuery {
    operation_type: Some("pricing".into()),
    ..Default::default()
}).await?;
let captured = backend.fetch(&id).await?;   // caller deserializes captured.payload
backend.flush().await?;                      // before shutdown
```

`DirectGCS`/`Wal` take an **injected** `DatabaseConnection` (build it via your
`rust-database` factory, or `capture::connect_database` for the URL in
`config.postgres_url`):

```rust
let db = capture::connect_database("postgres://user:pass@host:5432/db").await?;
let backend = capture::WalCapture::new(
    "/var/lib/capture/wal".into(), 67_108_864,
    "my-bucket".into(), "executions/".into(), db,
).await?;
```

> **WAL durability:** sealed segments are persisted and recovered on startup;
> the un-sealed active segment is lost on a hard process crash (bounded by
> `segment_size`); `flush()` loses nothing. See `openspec/specs/wal/spec.md`.

## Local infrastructure

`docker-compose.yml` brings up Postgres + a GCS emulator for running the
`direct-gcs`/`wal` backends locally (not used by tests):

```sh
docker compose up -d            # Postgres :5432, fake-gcs :4443, bucket "captures"
export STORAGE_EMULATOR_HOST=http://127.0.0.1:4443
docker compose down -v
```

## Testing

```sh
cargo test                                   # Noop + Memory (no Docker)
cargo test --features "wal direct-gcs"        # + unit/query tests
cargo test --features "wal direct-gcs" -- --ignored   # integration (needs Docker)
cargo bench --features wal                    # WAL capture latency (~1–5µs)
```

## Specs

Authoritative behaviour lives in `openspec/specs/{core,memory,direct-gcs,wal}/spec.md`.
