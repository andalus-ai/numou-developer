# M5l-a — Reconciliation Ledger Persistence

**Status:** M5l-a persistence foundation and M5l-b bounded comparison core implemented; repositories, provider adapters and orchestration remain follow-up slices.

This migration introduces the durable storage needed by the read-only API artifact reconciliation workflow.

## Tables

- `developer_api_artifact_reconciliation_runs`: tenant-scoped run identity, mode, state, trusted actor reference, correlation ID, resumable cursor, bounded progress counters, failure code and optimistic revision.
- `developer_api_artifact_reconciliation_findings`: stable tenant-scoped finding key, expected/observed digest and size, allowlisted observed content metadata, first/last-seen timestamps, observation count and attributable resolution fields.
- `developer_api_artifact_reconciliation_observations`: append-only per-run evidence for a finding.

## Invariants

- All three tables enable and FORCE row-level security using `numou.tenant_id`.
- Observation foreign keys include the provider tenant; a run or finding from another tenant cannot be referenced.
- A run's identity is immutable, progress counters are monotonic, and terminal states cannot be changed.
- Observation rows cannot be updated, deleted or truncated.
- Acknowledgement and final resolution retain separate actor, reason and timestamp fields. Findings retain their original expected and observed evidence.
- The schema does not add triggers or foreign-key paths that mutate `developer_api_artifacts`.
- No artifact lifecycle state or object bytes are changed by this milestone.

## Follow-up implementation slices

1. Implement PostgreSQL run/finding repositories with optimistic revision checks, stable finding keys and append-only observations.
2. Implement the Document Storage adapter using `DocumentStorage.inventory(StorageInventoryRequest)` and `head(StorageKey)`; map provider-neutral metadata into the application projection types.
3. Add tenant-scoped registry membership lookups and run orchestration around the bounded comparison core.
4. Persist each page's findings and append-only observations atomically with run progress/cursor advancement.
5. Add authenticated REST queries and attributable finding-resolution commands.
6. Extend Testcontainers coverage for cursor resume, idempotent observations, partial scans, concurrent starts, RLS and operator resolution.

## M5l-b — Bounded comparison core

`developer-api-catalog-application` now contains provider-neutral registry/storage projections, a discrepancy projection and `ArtifactReconciliationComparator`.

- Enforces a maximum of 1,000 entries per input page and rejects duplicate references rather than silently overwriting them.
- Compares a registry page with per-reference storage `HEAD` results, and a storage inventory page with a tenant-scoped registry-membership result. It deliberately does **not** assume independently paginated registry and storage cursors are aligned; doing so would create false missing/unregistered findings.
- Emits `OBJECT_MISSING`, `DIGEST_MISMATCH`, `METADATA_MISMATCH` and `UNREGISTERED_OBJECT`; matching objects do not create noisy `VERIFIED` findings.
- Generates a stable SHA-256 finding identity from the tenant and artifact reference, so a discrepancy changing type updates one logical finding rather than creating a second identity.
- Does not mutate lifecycle state, storage objects, or provider metadata.

The current schema is a persistence foundation, not a claim that end-to-end reconciliation is already operational.
