# rust-capture-backend

Generic execution capture system for replay. Domain-agnostic.

## Specs

```
openspec/specs/
├── core/spec.md        # Types, traits, config, factory, NoopCapture
├── memory/spec.md      # MemoryCapture (in-memory, LRU eviction)
├── direct-gcs/spec.md  # DirectGCSCapture (GCS + PostgreSQL)
└── wal/spec.md         # WalCapture (WAL + GCS + PostgreSQL)
```

## Implementation Order

```
/openspec:apply core
cargo check && cargo test

/openspec:apply memory
cargo check && cargo test

/openspec:apply direct-gcs
cargo check && cargo test --features direct-gcs

/openspec:apply wal
cargo check && cargo test --features wal
cargo bench --features wal
```

## Testing Requirements

- **Unit tests**: In each `src/*.rs` module under `#[cfg(test)] mod tests`
- **Integration tests**: In `tests/` directory
- **Testcontainers**: Use for PostgreSQL and fake-gcs-server in direct-gcs and wal integration tests
- **Benchmarks**: WAL capture latency must be ~1-5µs

## Key Constraints

1. **CaptureBackend is dumb storage** — stores bytes, returns bytes, no domain logic
2. **Noop is default** — capture disabled unless configured
3. **Caller handles replay** — fetch() returns bytes, caller deserializes and re-executes
4. **Metadata duplicated** — in payload (for replay) and separately (for query index)
5. **WAL hot path** — capture() must not block on network
6. **No `unsafe`** — `[lints.rust] unsafe_code = "forbid"`. The WAL uses an
   in-memory segment buffer (not a memory-mapped file). **Durability trade:**
   sealed segments are persisted to disk and recovered on startup; the
   un-sealed active segment is lost on a hard process crash (bounded by
   `segment_size`); `flush()` loses nothing. See the wal spec's "Durability
   boundary" requirement.
7. **No panics in library code** — `[lints.clippy] unwrap_used/expect_used/
   panic = "deny"`. Surface failures via `CaptureError`. `clippy.toml` allows
   these in tests; benches and integration-test helpers carry a file-level
   `#![allow(...)]` (they are separate crates, not "tests" to clippy).

## Local infrastructure

`docker-compose.yml` brings up the dependencies the `direct-gcs` / `wal`
backends need, for running/exploring the app locally. **It is not used by the
tests** — `cargo test` spins up its own testcontainers, so the compose stack is
optional for testing.

```
docker compose up -d        # Postgres + fake-gcs + bucket bootstrap
docker compose ps           # postgres healthy, gcs-init exited 0
docker compose down -v      # stop + wipe the pgdata volume
```

| Service   | Host address       | Credentials / notes                 |
|-----------|--------------------|-------------------------------------|
| Postgres  | `127.0.0.1:5432`   | user/pass/db = `postgres`           |
| fake-gcs  | `127.0.0.1:4443`   | bucket `captures` (created on `up`) |

**How the library consumes these** — the crate does *not* read `DATABASE_URL`.
The Postgres URL is passed through `[capture]` config; the GCS endpoint is read
from the `STORAGE_EMULATOR_HOST` env var by `storage_index::build_gcs_client`
(plain HTTP only — keep the `http://` scheme).

```sh
export STORAGE_EMULATOR_HOST=http://127.0.0.1:4443
```

```toml
# direct-gcs
[capture]
type = "direct_gcs"
gcs_bucket = "captures"
gcs_prefix = "executions/"
postgres_url = "postgres://postgres:postgres@127.0.0.1:5432/postgres"

# wal
[capture]
type = "wal"
wal_directory = "/tmp/capture-wal"
segment_size = 67108864
gcs_bucket = "captures"
gcs_prefix = "executions/"
postgres_url = "postgres://postgres:postgres@127.0.0.1:5432/postgres"
```

Keep `fsouza/fake-gcs-server` on a recent tag — old builds omit the `etag`
field `google-cloud-storage` 0.15 requires on upload (see compose comments).
