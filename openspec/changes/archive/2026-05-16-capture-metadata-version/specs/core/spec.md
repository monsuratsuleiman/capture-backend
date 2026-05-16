## MODIFIED Requirements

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

## Notes

`schema_version` is removed (not deprecated): a single opaque string conflated
separate replay signals. `Version { lib_version, orchestrator_version }`
replaces it; payload-format compatibility is subsumed by `lib_version`. There
is no back-compat for pre-change captures (none exist); the PostgreSQL
`schema_version` column is dropped and the two new `TEXT NOT NULL` columns are
added by migration `m0002` (no backfill).
