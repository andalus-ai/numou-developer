# M5l-a — Reconciliation Ledger Persistence

**Status:** Persistence foundation implemented; orchestration remains a follow-up slice.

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

1. Add application ports and value types for bounded registry pages, storage inventory, run progress and finding observations.
2. Implement PostgreSQL run/finding repositories with optimistic revision checks, stable finding keys and append-only observations.
3. Implement the Document Storage inventory adapter using `DocumentStorage.inventory(StorageInventoryRequest)` and `head(StorageKey)`.
4. Add bounded, resumable registry-to-storage and storage-to-registry page processors.
5. Add authenticated REST queries and attributable finding-resolution commands.
6. Extend Testcontainers coverage for cursor resume, idempotent observations, partial scans, concurrent starts, RLS and operator resolution.

The current schema is a persistence foundation, not a claim that end-to-end reconciliation is already operational.
