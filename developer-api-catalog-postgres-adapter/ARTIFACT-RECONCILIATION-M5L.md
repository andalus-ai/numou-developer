# M5l — API artifact reconciliation

**Status:** M5l-a schema, M5l-b bounded comparator, M5l-c PostgreSQL ledger, and the first M5l-d shared-storage inventory adapter are implemented. End-to-end orchestration and registry membership lookup remain outstanding.

## Ownership and safety

- Reconciliation is evidence-only and read-only against artifact lifecycle rows and storage objects.
- No object bytes, credentials, signed URLs, or raw provider responses are persisted.
- A provider inventory is bounded, tenant/prefix scoped, eventually consistent, and not a transactional snapshot.
- Provider errors must propagate. Only a positive empty result from `DocumentStorage.head` represents confirmed absence.
- An inventory observation alone is not proof of abandonment and must never trigger deletion, overwrite, or lifecycle transition.
- Registry and storage cursors are independent; never compare them as if they shared one ordering or snapshot.

## M5l-a — PostgreSQL ledger

Tables:
- `developer_api_artifact_reconciliation_runs`: tenant-scoped run identity, mode, state, trusted actor reference, correlation ID, resumable cursor, bounded progress counters, failure code and optimistic revision.
- `developer_api_artifact_reconciliation_findings`: stable tenant-scoped finding key, expected/observed digest and size, allowlisted observed content metadata, first/last-seen timestamps, observation count and attributable resolution fields.
- `developer_api_artifact_reconciliation_observations`: append-only per-run evidence for a finding.

All three tables enable and FORCE RLS. Observation foreign keys include the provider tenant. Run identity is immutable, progress is monotonic, terminal states are immutable, and observations cannot be updated/deleted/truncated.

## M5l-b — bounded comparison core

- Enforces a maximum of 1,000 entries per input page and rejects duplicate references.
- Compares registry pages with per-reference storage HEAD results, and storage inventory pages with tenant-scoped registry membership results.
- Emits `OBJECT_MISSING`, `DIGEST_MISMATCH`, `METADATA_MISMATCH`, and `UNREGISTERED_OBJECT`.
- Uses stable SHA-256 finding identity from tenant and artifact reference.
- Does not mutate lifecycle state or storage objects.

## M5l-c — PostgreSQL ledger

The application `ArtifactReconciliationLedger` port and `PostgresArtifactReconciliationLedger` implementation provide tenant-scoped run creation, optimistic revisions, atomic page progress/evidence commits, finding upserts, and append-only observations. Stale revisions and terminal writes are rejected.

Ambiguous-commit retry idempotency is not implemented. Automated retry orchestration must remain disabled until a durable page/observation idempotency key exists.

## M5l-d — shared Document Storage adapter

`ApiArtifactStorageInventory` is the application port. `DocumentStorageApiArtifactInventory` implements it using only the shared `numou-document-storage-spi` contract:
- inventory requests use the tenant UUID and the `api-catalog/` prefix, with page sizes capped at 1,000;
- opaque continuation tokens are passed through unchanged;
- returned keys are checked against the requested tenant and namespace;
- per-reference HEAD validates the canonical API Catalog artifact URI and tenant key;
- confirmed absence is represented as `Optional.empty()`; IO/provider failures remain failures;
- no write, delete, or object-content operation is exposed.

The adapter retains the existing `s3://api-catalog/...` artifact-reference format as a logical catalog identifier for backward compatibility. The storage SPI itself remains provider-neutral.

## Remaining work

1. Add tenant-scoped registry membership/page query contracts and PostgreSQL implementation.
2. Build a bounded orchestration service that advances one independent source cursor at a time and records partial failures without misclassifying provider errors.
3. Add durable page idempotency before enabling retries or automated resume after ambiguous commits.
4. Add authenticated REST queries and attributable finding acknowledgement/resolution.
5. Extend Testcontainers coverage for concurrent starts, cursor resume, partial scans, RLS and operator resolution.

The current work is a set of tested boundaries and persistence slices, not yet an operational end-to-end reconciliation job.
