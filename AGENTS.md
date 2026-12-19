# Repository agent guidance

## Architecture
- Keep Developer Platform capabilities modular; reuse Numou Foundation, Identity, Document Storage and other published capability contracts instead of creating duplicate domain services.
- Preserve API Catalog boundaries: domain and application modules must not depend on Quarkus, JDBC, PostgreSQL, S3/RustFS SDKs, or REST transport types.
- Keep provider-specific storage behavior behind the shared `numou-document-storage-spi` contract. Never access a bucket or provider SDK from API Catalog domain/application code.
- Derive tenant and actor from trusted execution context. Never accept either as authority from request DTOs, object metadata, or continuation tokens.
- Iket owns gateway routing/enforcement; Numou Developer owns developer-facing API catalog, app credentials, usage and billing metadata.

## Data integrity and tenancy
- All API Catalog PostgreSQL reads/writes must use `ApiCatalogJdbcTransactionManager` and tenant-local `numou.tenant_id` context.
- Every new tenant-owned table must enable and FORCE PostgreSQL RLS, with explicit tenant-scoped foreign keys and supporting indexes.
- Immutable artifact identity, digests, lifecycle history, cleanup audit, and reconciliation observations must remain immutable/append-only as appropriate.
- M5l reconciliation is read-only against artifact lifecycle rows and object bytes. Findings must never trigger lifecycle transitions, overwrite objects, or deletion.
- Treat provider inventory as eventually consistent and not a transactional snapshot. A single missing or unregistered observation is not proof of abandonment.
- Only a positive empty result from storage HEAD confirms absence. Provider errors, timeouts, permission failures and malformed metadata must remain failures/partial-scan evidence, never missing-object findings.
- Keep registry and storage pagination independent; never assume their cursors align.
- Registry keyset pagination is deterministic but not a multi-page snapshot. Concurrent registry changes must be surfaced as scan limitations rather than assumed stable.
- Registry artifact content length is optional. Never invent an expected length or report a mismatch when the registry has no recorded value.
- Persist bounded metadata only; never persist object bytes, signed URLs, credentials, raw provider responses, or tenant IDs in metric labels.
- Every page commit must carry a stable source-scoped idempotency key. A matching receipt and payload digest make replay safe; reusing a key for different evidence must fail.
- Keep registry and storage cursors in separate run columns. The legacy continuation cursor is compatibility/diagnostic state only and must not drive FULL-mode orchestration.
- Do not retry a page with a newly generated idempotency key after an ambiguous commit; replay the exact source, key, and payload.

## Build and runtime
- Use Java 21 and the shared Numou Framework Quarkus platform version. The framework parent currently manages Quarkus 4.0.2; do not add a competing local BOM/version override unless the shared framework migration requires it.
- Keep pure domain/application modules framework-neutral.
- Run the Developer Platform Maven reactor and PostgreSQL Testcontainers tests in CI. Do not report tests as passing unless the workflow confirms it.

## M5l reconciliation implementation sequence
- M5l-a: tenant-isolated run/finding/observation schema.
- M5l-b: bounded provider-neutral comparison core.
- M5l-c: atomic PostgreSQL page ledger.
- M5l-d: shared Document Storage inventory/HEAD adapter.
- M5l-e: tenant-scoped registry keyset inventory and membership query.
- M5l-f: independent source cursors and immutable page receipts with payload-digest replay protection.
- M5l-g: one-page-per-invocation orchestration, explicit source completion, fair FULL-mode source selection, safe provider-error propagation, retry-safe separate completion, and explicit PARTIAL/FAILED/CANCELLED termination.
- Do not terminalize a run in the same request that commits its final page. Keep page receipt replay possible while RUNNING; use completeIfReady as a separate idempotent operation.
- For crash-safe page processing, persist the complete PageCommit returned by prepareNextPage before commitPreparedPage. Replay that exact payload after ambiguous commit; do not re-fetch provider data as a substitute.
- Every page retry must reuse the original expected revision, input source cursor, source and idempotency key. A fresh step uses the committed revision and returned cursor.
- M5l-h: expose tenant-scoped run history/detail and run-associated finding queries; authorize reads with the existing API Catalog read policy and operator actions with the existing manage policy.
- Reconciliation finding acknowledgement/resolution/false-positive actions must derive actor and tenant from trusted ExecutionContext, require a non-anonymous actor and a bounded reason, and preserve separate acknowledgement versus resolution attribution.
- Finding disposition updates are conditional state transitions (OPEN -> ACKNOWLEDGED; OPEN or ACKNOWLEDGED -> RESOLVED/FALSE_POSITIVE). They must never mutate artifact lifecycle or observations.
- Run/finding list endpoints must cap page size and apply tenant scoping in SQL in addition to PostgreSQL RLS.
- Next: Testcontainers coverage for operator state transitions, tenant isolation, concurrent updates, and audit/history; then scheduling/lease ownership.
