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
- For Mutiny callbacks returning generic empty optionals, use an explicit type witness (for example, `Optional.<PageCommit>empty()`) when the surrounding target type cannot be inferred by javac.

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
- M5l-h: tenant-scoped run/finding reads and attributable operator actions use existing API Catalog authorization policies.
- M5l-i: worker claims use an expiring lease plus a fresh UUID fencing token. Claim/renew/release advance the run revision because the database run guard requires every update to be revisioned.
- Every page commit and terminal transition performed by a leased worker must pass its fencing token. Unleased operations are rejected after a run has ever been leased; an expired/replaced worker cannot advance progress or finish the run.
- Lease release expires the lease but retains its fencing token; a later claim must use a different token. Exact durable page-receipt replay remains allowed before lease/revision checks.
- Lease expiry is checked against the database clock in the atomic progress/terminal SQL statements. Lease operations are tenant-scoped and conditional.
- CI dependency checkout builds use `-Dmaven.test.skip=true` when installing external contracts; `-DskipTests` still compiles their test sources and can fail on unrelated upstream test compilation defects. The Developer Platform's own `verify` remains test-enabled.
- M5l-j: persist the complete prepared PageCommit in an immutable, tenant-RLS-protected PostgreSQL write-ahead table before attempting its ledger commit. The row remains pending until the matching source-scoped page receipt exists.
- Prepared-page identity is tenant + run + source + idempotency key. Reusing a key with different evidence must fail. expectedRevision is a concurrency precondition, not evidence; a takeover may rebase only that field after claiming a fresh lease token.
- A worker invocation is tenant-scoped and processes at most one page. The tenant dispatcher must supply the trusted tenant/run; never enumerate tenants or bypass RLS in the API Catalog worker.
- Prepared-page writes must carry the active worker fencing token and atomically lock/validate the RUNNING run's revision, lease expiry and selected source cursor before insert. Serialize writes per run and reject a second distinct pending page.
- Worker recovery first checks for a pending prepared page and reuses it. Only when none exists may it fetch and compare a new provider page. Persist the prepared payload before calling the fenced ledger commit.
- A pending page is considered committed only when its matching immutable page receipt exists. Do not mutate/delete prepared payloads; receipt existence is the completion marker.
- Keep lease duration bounded (maximum five minutes in the application worker). Provider retry pacing/backoff belongs to the tenant scheduler; provider failures must not advance cursors or synthesize findings.
- M5l-k: the host tenant dispatcher invokes ArtifactReconciliationScheduler.dispatchDue with one trusted tenant, owner, bounded page size, and bounded run batch. API Catalog never enumerates tenants or bypasses RLS.
- Due-run selection is tenant-scoped, deterministic, bounded to 50 runs, and excludes active leases. Each run is still claimed with a fresh fencing token before one page is processed.
- Persist consecutive failure count, next_attempt_at, last failure code/time on the run. Retry decisions use deterministic per-run jitter, exponential backoff from five seconds capped at fifteen minutes, and a maximum of ten consecutive failures.
- Classify permanent input/configuration and SQL integrity/auth/schema errors as terminal; use FAILED when no page evidence exists and PARTIAL after committed evidence. Transient provider/network/availability failures retry.
- A failed fenced worker records retry state and expires its own lease atomically. A successful page clears consecutive failures; the next dispatch resumes from durable cursors or the prepared page.
- A tenant dispatcher may run multiple independent tenant invocations, but each dispatchDue call is sequential and bounded. Do not use one global RLS-bypassing query to discover tenants.
- M5l-l: expose a tenant-authorized operational snapshot through a read-only application port and REST endpoint. Counts include due/retrying runs, oldest due/retry timestamps, active/expired leases, pending prepared pages, PARTIAL and FAILED runs. Queries run under tenant RLS and explicit tenant predicates; snapshots and metric dimensions must not expose tenant identifiers, object keys, provider payloads, or credentials.
- Operational snapshot is an operator read model, not a scheduler trigger or global metrics exporter. Host platform owns tenant enumeration, global concurrency, fairness and metric aggregation; it may poll each tenant endpoint through authorized context.
- Keep observability bounded and aggregate-only. Do not add per-run/per-artifact metric labels or expose lease tokens/owners in broad tenant dashboards.
- M5l-m: host-facing `TenantReconciliationDispatchCoordinator` accepts only caller-supplied tenant IDs plus dispatch closures resolved from trusted host execution contexts. It applies a process-local global concurrency cap, FIFO fairness across queued tenants, one queued/active invocation per tenant, a strict bounded pending queue with explicit backpressure, and stop-accepting/drain lifecycle. It must not enumerate tenants, create tenant contexts, own/shutdown host executors, or claim a cluster-wide concurrency guarantee. Hosts with multiple replicas must add shared/distributed admission control if they require a cluster-wide cap; database fencing leases remain authoritative for run ownership.
- The coordinator's concurrency cap is process-local and counts active tenant dispatches, not provider requests or individual runs. `ArtifactReconciliationScheduler.dispatchDue` remains sequential and tenant-scoped; host quotas should control how frequently each authorized tenant is submitted. Never attach tenant IDs, run IDs, or worker owner values to metric labels.
- During shutdown, call `stopAccepting`, await `drained`, then shut down host-owned executors/resources. Accepted queued work drains; new submissions fail. Do not cancel active work merely to stop the local dispatcher.
- Keep duplicate tenant submissions rejected while a tenant is queued or active. Queue saturation must fail explicitly with `DispatchBackpressureException`; do not silently drop or accumulate unbounded work.
