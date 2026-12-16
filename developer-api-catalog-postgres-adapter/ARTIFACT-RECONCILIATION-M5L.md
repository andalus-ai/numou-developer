# M5l-a — Reconciliation Ledger Persistence

**Status:** M5l-a persistence foundation, M5l-b bounded comparison core, and the first M5l-c PostgreSQL ledger implementation are in place. Storage integration and orchestration remain follow-up work.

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

## M5l-c — PostgreSQL ledger

The application port `ArtifactReconciliationLedger` and PostgreSQL implementation `PostgresArtifactReconciliationLedger` provide:

- Tenant-scoped run creation, relying on the partial unique index to reject concurrent active runs for the same tenant and scan mode.
- Optimistic run revision checks for page commits and terminal transitions.
- Atomic page persistence: run cursor/progress advances in the same transaction as finding upserts and append-only observations.
- Stable finding-key upserts that preserve operator acknowledgement/resolution attribution while refreshing observed evidence.
- Bounded page input (maximum 1,000 findings) and metadata-only persistence.

A stale page revision or terminal run is rejected. Database errors propagate and roll back cursor advancement and page evidence together. This first slice does not yet provide end-to-end retry idempotency for an ambiguously committed page; a durable page/observation idempotency key is a required follow-up before automated retries are enabled.

## Follow-up implementation slices

1. Implement the Document Storage adapter using `DocumentStorage.inventory(StorageInventoryRequest)` and `head(StorageKey)`; map provider-neutral metadata into the application projection types.
2. Add tenant-scoped registry membership lookups and run orchestration around the bounded comparison core.
3. Add authenticated REST queries and attributable finding-resolution commands.
4. Extend Testcontainers coverage for concurrent starts, cursor resume, ambiguous commit retries, partial scans, RLS and operator resolution.

## M5l-b — Bounded comparison core

`developer-api-catalog-application` now contains provider-neutral registry/storage projections, a discrepancy projection and `ArtifactReconciliationComparator`.

- Enforces a maximum of 1,000 entries per input page and rejects duplicate references rather than silently overwriting them.
- Compares a registry page with per-reference storage `HEAD` results, and a storage inventory page with a tenant-scoped registry-membership result. It deliberately does **not** assume independently paginated registry and storage cursors are aligned; doing so would create false missing/unregistered findings.
- Emits `OBJECT_MISSING`, `DIGEST_MISMATCH`, `METADATA_MISMATCH` and `UNREGISTERED_OBJECT`; matching objects do not create noisy `VERIFIED` findings.
- Generates a stable SHA-256 finding identity from the tenant and artifact reference, so a discrepancy changing type updates one logical finding rather than creating a second identity.
- Does not mutate lifecycle state, storage objects, or provider metadata.

The current schema is a persistence foundation, not a claim that end-to-end reconciliation is already operational.


The repository integration test now exercises page persistence, optimistic stale-page rejection, cursor advancement, append-only observation creation, and terminal-run protection.
