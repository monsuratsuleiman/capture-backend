## Context

`CaptureMetadata` currently exposes `schema_version(&self) -> &str`, stored as
`ExecutionCapture.schema_version: String` and indexed as a single
`schema_version TEXT NOT NULL` Postgres column. The system captures executions
for later replay; replay tooling must decide whether a stored capture can still
be deserialized *and* whether re-execution would be semantically valid. One
opaque string cannot express both the producing library and the orchestrator.
The crate is pre-1.0 with no production captures, and is `unsafe`-free /
panic-free under the `[lints]` gate.

## Goals / Non-Goals

**Goals:**
- Replace `schema_version` with a structured, mandatory `Version`
  (`lib_version`, `orchestrator_version`).
- Keep both values queryable as first-class Postgres columns.
- Preserve the lint gate (no `unsafe`, no `unwrap`/`expect`/`panic` in lib) and
  the WAL latency / no-syscall hot path.

**Non-Goals:**
- Backward compatibility for captures produced before this change (none exist).
- A separate payload-format/schema version (intentionally subsumed by
  `lib_version`).
- Semantic-version parsing/comparison — values stay opaque `String`s.
- Changing replay logic itself (caller-owned).

## Decisions

**1. `Version` is a plain struct, both fields mandatory.**
`pub struct Version { pub lib_version: String, pub orchestrator_version: String }`
deriving `Debug, Clone, PartialEq, Eq, Serialize, Deserialize`. No `Option`, no
defaults. Alternative considered: keep `schema_version` as a third field —
rejected because a lib version implies its serialization format, so a separate
format version is redundant signal.

**2. Trait returns by value: `fn version(&self) -> Version`.**
Mirrors the existing `to_map(&self) -> HashMap<..>` ownership pattern; avoids
forcing implementors to store a `Version`. This is a **breaking** trait change;
acceptable pre-1.0. Alternative `-> &Version` rejected (forces a stored field).

**3. `schema_version` removed entirely (subsumed by `lib_version`).**
Rationale: payload-format compatibility is a function of the producing lib
version. Replay tooling keys both deserializability and semantic validity off
`lib_version`. This is the central judgement of the change.

**4. `CaptureQuery` gains `lib_version`/`orchestrator_version` as `Option`
filters.** `Option` means "apply this filter or not", consistent with the
existing `operation_type`/`execution_id` filters — it does **not** make the
stored field nullable. The columns remain `NOT NULL`.

**5. Additive `m0002` migration, no backfill.**
`Migrator::migrations()` → `[m0001, m0002]`. `m0002.up()`:
`ALTER TABLE execution_captures DROP COLUMN schema_version`,
`ADD COLUMN lib_version TEXT NOT NULL`,
`ADD COLUMN orchestrator_version TEXT NOT NULL`. No `UPDATE`/backfill and no
transitional `DEFAULT` — there is no data to preserve. `down()` reverses (drop
the two, re-add `schema_version TEXT NOT NULL`). Keeping `m0001` untouched and
adding `m0002` follows migration hygiene even though the table is effectively
empty, so the migration sequence stays append-only for any future environment.

**6. No payload back-compat.** `ExecutionCapture` changes shape; old bincode
blobs would not deserialize. No `LegacyExecutionCapture`, no dual-deserialize
in `direct_gcs::fetch` or WAL recovery. Justified by zero existing captures;
avoids carrying a legacy type forever.

**Sub-decision (open, low-risk): index shape.** Add two single-column btree
indexes `idx_captures_lib_version` and `idx_captures_orchestrator_version`,
mirroring the existing per-dimension indexes. A composite
`(lib_version, orchestrator_version)` is deferred unless query patterns show
the pair is always filtered together — the proposer may choose either; default
to two single-column indexes.

## Risks / Trade-offs

- **Breaking API for all `CaptureMetadata` implementors** → Mitigation:
  pre-1.0; every in-repo impl (tests/benches) is updated in the same change;
  documented in proposal + README.
- **Old captures become unreadable** → Accepted: no existing captures; calling
  it out explicitly in proposal/spec prevents silent surprise.
- **`Version` returned by value allocates two `String`s per `capture()`** →
  Negligible vs. existing `to_map()` allocation; WAL hot-path bench
  (`wal_capture_64b`) re-run to confirm it stays within ~1–5µs.
- **Migration ordering** → `m0002` is append-only; `down()` provided for
  reversibility; `db::connect` runs `Migrator::up` idempotently.

## Migration Plan

1. Land code + `m0002` together. `db::connect` applies `m0001` then `m0002`
   on next startup; fresh databases reach the final schema directly.
2. Rollback: revert the change and run `m0002.down()` (re-adds
   `schema_version`); no data migration since the table holds nothing of value
   pre-1.0.
3. No phased rollout / dual-write needed (no existing data, single-component
   ownership of the schema via the `db` seam).

## Open Questions

- Index shape (two single-column vs. one composite) — see sub-decision;
  resolve during `/opsx:apply` based on expected query patterns. Defaulting to
  two single-column btree indexes.
