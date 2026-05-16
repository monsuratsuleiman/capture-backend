## 1. Core types & trait

- [x] 1.1 Add `pub struct Version { pub lib_version: String, pub orchestrator_version: String }` to `src/types.rs` (derive Debug, Clone, PartialEq, Eq, Serialize, Deserialize); re-export from `src/lib.rs`
- [x] 1.2 `src/types.rs`: replace `ExecutionCapture.schema_version: String` with `version: Version`
- [x] 1.3 `src/types.rs`: add `version: Version` to `CaptureRef`
- [x] 1.4 `src/types.rs`: add `lib_version: Option<String>` and `orchestrator_version: Option<String>` to `CaptureQuery` (optional filter selectors)
- [x] 1.5 `src/metadata.rs`: replace `fn schema_version(&self) -> &str` with `fn version(&self) -> Version`

## 2. Backends

- [x] 2.1 `src/direct_gcs.rs` `capture()`: build `version` from `metadata.version()`; remove `schema_version`
- [x] 2.2 `src/wal.rs` `capture()`: same; confirm no schema_version in recovery/`read_segment_entries` (no back-compat fallback)
- [x] 2.3 Confirm `fetch()` paths do not reference a legacy struct (no `LegacyExecutionCapture`)

## 3. SeaORM persistence

- [x] 3.1 `src/db.rs` `captures::Model`: replace `schema_version` field with `lib_version` + `orchestrator_version`
- [x] 3.2 `src/db.rs`: add `m0002` migration module; `Migrator::migrations()` returns `[m0001, m0002]`
- [x] 3.3 `m0002.up()`: DROP COLUMN `schema_version`; ADD `lib_version TEXT NOT NULL`, `orchestrator_version TEXT NOT NULL` (no backfill / no DEFAULT); add btree indexes `idx_captures_lib_version`, `idx_captures_orchestrator_version`
- [x] 3.4 `m0002.down()`: reverse (drop the two columns + indexes, re-add `schema_version TEXT NOT NULL`)
- [x] 3.5 `pg_insert_index`: Set `lib_version`/`orchestrator_version` from `capture.version`
- [x] 3.6 `pg_query`: map rows → `CaptureRef` including `version`
- [x] 3.7 `build_query`: apply `lib_version`/`orchestrator_version` eq-filters when `Some`; keep deterministic SQL; update the pure unit tests

## 4. Consumers (CaptureMetadata impls)

- [x] 4.1 Unit-test impls: `src/noop.rs`, `src/memory.rs`, `src/wal.rs` — replace `schema_version()` with `version()`
- [x] 4.2 Integration tests: `tests/core.rs`, `tests/memory_integration.rs`, `tests/direct_gcs_integration.rs`, `tests/wal_integration.rs` (incl. the hand-crafted `ExecutionCapture` in the recovery test → `version`)
- [x] 4.3 `benches/wal_capture.rs` `BenchMeta::version()`
- [x] 4.4 `README.md`: update the `CaptureMetadata` usage example (`schema_version` → `version` with `lib_version`/`orchestrator_version`)

## 5. Spec & doc sync (during apply)

- [x] 5.1 Update `openspec/specs/direct-gcs/spec.md` and `openspec/specs/wal/spec.md` Technical-Design pseudo-code + SeaORM migration references (`schema_version` → `version`/columns); these have no normative `schema_version` scenarios
- [ ] 5.2 Ensure the `core` spec delta archives cleanly into `openspec/specs/core/spec.md` via `/opsx:archive`

## 6. Verification gate

- [x] 6.1 `cargo fmt -- --check` clean; `cargo check` (default) clean
- [x] 6.2 `cargo clippy --all-features --all-targets -- -D warnings` → 0 (crate stays `unsafe`-free; no `unwrap`/`expect`/`panic!` in library code)
- [x] 6.3 `cargo test --features "wal direct-gcs"` (Docker-free) green
- [x] 6.4 `cargo test --features "wal direct-gcs" -- --ignored` with Docker: direct-gcs 3/3 + wal 3/3 (incl. recovery)
- [x] 6.5 `cargo bench --features wal` — `wal_capture_64b` within ~1–5µs
- [ ] 6.6 `openspec validate --specs --strict` passes after archive
