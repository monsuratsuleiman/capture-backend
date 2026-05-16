## Why

A capture is replayed later, and replay tooling needs to know *what produced
it* to judge whether re-execution is valid. The current single
`CaptureMetadata::schema_version() -> &str` conflates distinct signals into one
opaque string. We want the domain **lib version** and the **orchestrator
version** as separate, mandatory fields. Payload-format/schema compatibility is
considered subsumed by `lib_version` (a given lib version implies its
serialization format), so `schema_version` is removed rather than kept.

## What Changes

- **BREAKING**: `CaptureMetadata::schema_version(&self) -> &str` is replaced by
  `version(&self) -> Version`. Every `CaptureMetadata` implementor must change.
- New public type `Version { lib_version: String, orchestrator_version: String }`
  (both mandatory; never `Option`).
- **BREAKING**: `ExecutionCapture.schema_version: String` → `version: Version`.
- `CaptureRef` gains `version: Version` (parity with stored data).
- `CaptureQuery` gains optional **filter** fields `lib_version: Option<String>`
  and `orchestrator_version: Option<String>` (`Option` = "filter applied or
  not", like the existing `operation_type` filter — the stored data stays
  mandatory).
- PostgreSQL index: `schema_version` column removed; `lib_version` and
  `orchestrator_version` `TEXT NOT NULL` columns added via an additive
  migration (no backfill — there is no existing data to preserve).
- **BREAKING**: pre-change bincode payloads are unsupported (no back-compat
  fallback; there are no existing captures).

## Capabilities

### New Capabilities

_None._

### Modified Capabilities

- `core`: the **CaptureMetadata trait** requirement and the core types
  (`ExecutionCapture`, `CaptureRef`, `CaptureQuery`, new `Version`) change.
  No other spec has normative requirements on `schema_version`.

## Impact

- **API (breaking)**: `CaptureMetadata` trait, `ExecutionCapture`,
  `CaptureRef`, `CaptureQuery`, new `Version` (`src/metadata.rs`,
  `src/types.rs`).
- **Backends**: `src/direct_gcs.rs`, `src/wal.rs` (`capture()` builds
  `version`; no fallback in `fetch()`/recovery).
- **Persistence**: `src/db.rs` — SeaORM entity, `pg_insert_index`,
  `pg_query`/`build_query`, and a new `m0002` migration (drop
  `schema_version`, add the two columns).
- **Consumers**: every `CaptureMetadata` impl in unit tests, integration
  tests, and the benchmark; `README.md` usage example.
- **Dependencies**: none added/removed. Crate stays `unsafe`-free and
  panic-free (lint gate unchanged).
