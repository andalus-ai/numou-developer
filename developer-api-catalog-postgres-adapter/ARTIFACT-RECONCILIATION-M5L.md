# M5l — API artifact reconciliation

**Status:** M5l-a through M5l-g provide the tenant-scoped schema, comparator, PostgreSQL ledger, shared storage adapter, registry inventory, page receipts and bounded orchestrator. M5l-h operator APIs and M5l-i fenced leases are integrated; M5l-j adds crash-safe prepared-page storage and a one-page worker; M5l-k adds tenant-scoped dispatch and durable retry scheduling.

## Ownership and safety

- Reconciliation is evidence-only and read-only against artifact lifecycle rows and storage objects.
- No object bytes, credentials, signed URLs, or raw provider responses are persisted.
- Storage inventory is bounded, tenant/prefix scoped, eventually consistent, and not a transactional snapshot.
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
- Does not report a content-length mismatch when the registry has no recorded expected length.

## M5l-c — PostgreSQL ledger

The application `ArtifactReconciliationLedger` port and `PostgresArtifactReconciliationLedger` implementation provide tenant-scoped run creation, optimistic revisions, atomic page progress/evidence commits, finding upserts, and append-only observations. Stale revisions and terminal writes are rejected.

M5l-f adds source-scoped immutable page receipts. Each receipt stores a SHA-256 digest of the canonical page payload and the revision committed by that page. A replay with the same tenant/run/source/key and identical payload returns the original committed revision without adding observations or advancing counters. Reusing that key with a different payload is rejected. The receipt, selected source cursor, progress counters, finding upserts and observations are committed in one PostgreSQL transaction. Callers must reuse the exact key and payload after an ambiguous commit; generating a new key would defeat replay protection.

## M5l-d — shared Document Storage adapter

`ApiArtifactStorageInventory` is the application port. `DocumentStorageApiArtifactInventory` implements it using only the shared `numou-document-storage-spi` contract:
- inventory requests use the tenant UUID and the `api-catalog/` prefix, with page sizes capped at 1,000;
- opaque continuation tokens are passed through unchanged;
- returned keys are checked against the requested tenant and namespace;
- per-reference HEAD validates the canonical API Catalog artifact URI and tenant key;
- confirmed absence is represented as `Optional.empty()`; IO/provider failures remain failures;
- no write, delete, or object-content operation is exposed.

The adapter retains the existing `s3://api-catalog/...` artifact-reference format as a logical catalog identifier for backward compatibility. The storage SPI itself remains provider-neutral.

## M5l-e — registry inventory and membership

`ApiArtifactRegistryInventory` is the application read port. `PostgresApiArtifactRegistryInventory` reads the tenant-scoped artifact lifecycle registry:
- pages are keyset-paginated by the unique artifact reference, ordered deterministically, and bounded to 1,000 rows;
- continuation cursors are opaque URL-safe Base64 tokens, validated before use and never treated as tenant authority;
- membership lookup accepts at most 1,000 unique references and returns only references owned by the trusted tenant;
- tombstoned `DELETED` artifacts are excluded from active registry membership;
- all queries run through `ApiCatalogJdbcTransactionManager`, with tenant context and explicit tenant predicates;
- registry content length remains nullable because older or not-yet-enriched lifecycle rows may not have a recorded length. Comparator logic skips length comparison when it is unknown.

Registry keyset pagination is deterministic but is not a multi-page database snapshot. Concurrent registry changes may be observed between pages; orchestration must preserve that limitation and never interpret one pass as a globally consistent snapshot.

## M5l-f — independent source cursors and durable page receipts

Migration V7 adds independent `registry_cursor` and `storage_cursor` fields plus an RLS-protected, append-only page receipt table. Page receipts are unique by tenant, run, source and idempotency key. The adapter hashes the complete bounded page payload, checks for an existing receipt before checking the optimistic revision, and returns the original committed revision for an exact replay. A payload mismatch under an existing key is rejected. Source cursor advancement, page counters, finding upserts, append-only observations and receipt insertion share one transaction. The older `continuation_cursor` remains as a last-page compatibility/diagnostic field and must not be used as the source of truth for FULL scans.

## M5l-g — bounded page orchestration

Migration V8 adds explicit `registry_complete` and `storage_complete` flags plus `last_page_source`. A terminal page is committed with a null next cursor and its source-complete flag in the same transaction as its page receipt and evidence. This avoids confusing an initial null cursor with an exhausted source. `ArtifactReconciliationLedger.find` returns the current run snapshot, including both cursors, completion flags and revision.

`ArtifactReconciliationOrchestrator.processNextPage` performs exactly one bounded source page per call. Terminal run completion is a separate idempotent `completeIfReady` operation, deliberately not part of the final page request: if a final page response is lost, the caller can replay its original receipt while the run is still RUNNING, then complete it. The caller supplies the source, expected revision, input cursor and stable idempotency key. `prepareNextPage` returns the immutable `PageCommit` containing the input cursor, output cursor and full bounded findings payload; a crash-safe caller must persist that payload before invoking `commitPreparedPage`. `processNextPage` is a convenience composition for non-durable callers. For registry pages it performs sequential per-reference storage HEAD calls; for storage pages it performs one tenant-scoped registry membership lookup. Findings and cursor progress are committed only after all provider calls for that page succeed. A provider exception propagates and leaves the run cursor, counters and evidence unchanged; it is never converted into an `OBJECT_MISSING` finding. Exact ambiguous-commit retries must call `commitPreparedPage` with the original persisted `PageCommit` (including the original input cursor and findings) so the ledger receipt can replay before optimistic revision checks. Re-fetching provider inventory is not a substitute for replaying the original prepared payload because provider inventory may change between attempts. The next page uses the committed revision and returned source cursor.

For FULL scans, `nextSource` alternates registry and storage pages using `last_page_source`, while allowing a completed source to be skipped. A run is marked COMPLETED only when every source required by its scan mode is explicitly complete. `terminate` supports deliberate PARTIAL, FAILED and CANCELLED outcomes; PARTIAL is rejected unless at least one page has committed. Provider failures are surfaced to the caller rather than silently terminalizing a run, allowing an operator/scheduler to retry or explicitly end the run as PARTIAL.

## M5l-i — worker leases and fencing

Migration V9 adds a lease owner, expiry and UUID fencing token to each reconciliation run. `claimLease` atomically claims an unleased or expired RUNNING run; a new claim must use a fresh token. `renewLease` and `releaseLease` are conditional on the current token, and an expired or replaced token cannot renew or commit another page. Release expires the lease while retaining the token so legacy unleased commits remain disabled after the first lease claim. Lease mutations advance the run revision to satisfy the database's monotonic revision trigger; callers must reload the run revision after claim/renew/release before preparing a new page.

Leased workers must use the token-aware `commitPage` or `commitPreparedPage` overload and the token-aware `finish` overload for COMPLETED/PARTIAL/FAILED/CANCELLED transitions. The fencing check and cursor/revision advancement or terminal transition happen in the same SQL update. Lease expiry is evaluated with the database clock, not a caller-supplied observation timestamp. An unleased commit is accepted only before a run has ever been claimed. Exact durable page-receipt replay is checked before lease fencing so a response-lost commit can be safely acknowledged even after lease expiry or takeover. Continue to persist the complete prepared page before committing; leases do not replace durable page payload storage.

The CI dependency bootstrap now uses `-Dmaven.test.skip=true` when installing checked-out upstream Security, Identity and Document contracts. The prior `-DskipTests` still ran `testCompile` and failed in an upstream Identity test (`PersonProfileTest`, String passed where boolean was expected), before Developer Platform compilation. The Developer Platform's own `mvn verify` remains test-enabled.
## M5l-h — authenticated operator APIs

The REST adapter exposes tenant-scoped reconciliation run list/detail and run-associated finding queries under the API Catalog resource. Read operations use the existing `ApiCatalogAuthorizationPort.requireCanRead`; acknowledgement, resolution and false-positive actions use `requireCanManage`. Tenant and actor are taken only from trusted `ExecutionContext`, never from request bodies. List sizes are bounded to 100 rows. Finding queries are scoped to findings observed by the selected run. Disposition changes are conditional transitions: OPEN to ACKNOWLEDGED, and OPEN/ACKNOWLEDGED to RESOLVED or FALSE_POSITIVE. Acknowledgement and resolution attribution remain separate, with a required reason and verified actor. These operations do not alter artifact lifecycle or append/edit observations.

The Developer Platform CI now installs the shared `numou-bom` from the pinned Numou source checkout before building extracted capability reactors. The previous M5l-g workflow failed because `numou-security`'s root POM imported `numou-bom` from GitHub Packages (401) even though the BOM source was already checked out; installing only the framework reactor metadata did not install that BOM artifact. The updated workflow must be re-run and confirmed before treating the dependency chain as healthy.

## M5l-j — crash-safe worker and prepared-page write-ahead store

Migration V10 adds an immutable, tenant-RLS-protected prepared-page table. Before a worker commits a page to the reconciliation ledger, it stores the complete bounded PageCommit payload as JSONB with a SHA-256 evidence digest. The write carries the worker fencing token and locks the run row while validating RUNNING state, exact revision, unexpired lease and source cursor; a stale worker cannot leave an orphaned prepared page after lease takeover. Only one distinct pending prepared page is allowed per run. Prepared rows are never updated or deleted. A row is considered consumed only when the matching immutable source-specific page receipt exists.

The digest excludes expectedRevision because it is a concurrency precondition rather than evidence. After an expired lease is taken over, a new worker may rebase only expectedRevision to the newly claimed run revision; source, input cursor, idempotency key, findings, continuation cursor, completion flag, counts and observation time remain unchanged. A repeated source/key with different evidence is rejected.

ArtifactReconciliationWorker.runOnePage is an explicit tenant-scoped worker entry point. The tenant dispatcher supplies the trusted tenant and run; this worker does not enumerate tenants or bypass RLS. Each invocation claims a fresh fencing token, processes at most one page, persists the prepared payload before commit, then releases the lease or completes the run. Recovery checks for a pending prepared page before contacting providers. Provider errors do not create findings or advance progress.

Lease duration is bounded to five minutes by the application worker. Retry pacing/backoff is owned by the tenant scheduler that invokes this worker; an expired lease is the recovery boundary after a process crash. This milestone supplies the crash-safe one-page worker primitive, not a global cross-tenant scheduler.

## M5l-k — tenant-scoped dispatch and durable retry policy

Migration V11 adds consecutive failure count, next-attempt time and bounded last-failure metadata to each run, with an index for due RUNNING runs. The PostgreSQL ledger lists due work only inside the supplied tenant context, excludes active leases, and returns a deterministic bounded batch (maximum 50).

ArtifactReconciliationScheduler.dispatchDue is the tenant-scoped dispatch entry point. The host platform's tenant scheduler/dispatcher supplies the trusted tenant, worker owner and bounded execution settings. Each due run is processed sequentially and each worker invocation claims a fresh fencing token and processes at most one page. The scheduler obtains a fresh clock instant for each run claim so long batches do not reuse an already-expired lease deadline. No cross-tenant enumeration or RLS bypass is introduced.

ReconciliationRetryPolicy classifies invalid input/configuration and SQL integrity/auth/schema failures as permanent. Other failures are retried with deterministic per-run jitter, exponential backoff starting at five seconds and capped at fifteen minutes. Ten consecutive failures or a permanent failure terminalizes the run: FAILED when no page evidence has been committed, or PARTIAL when the run already contains page evidence. Only safe failure codes and timestamps are stored; exception messages and provider payloads are not persisted. A failed worker records retry metadata and expires its lease atomically; a successful page resets consecutive failures. The worker continues to recover a durable prepared page before contacting providers.

## CI follow-up after M5l-j/k merge

The first post-merge Developer Platform CI run (#74, commit `8577260bc48694e5ed7e308d0800da1dca8dc75b`) failed during PostgreSQL adapter compilation. The failure was Java generic inference for the empty branch in `PostgresPreparedReconciliationPageStore.findPending`: `Optional.empty()` inferred as `Optional<Object>` inside the Mutiny transaction callback. The follow-up uses `Optional.<PageCommit>empty()` so the callback's result type is explicit. This is a build repair, not evidence that the full reactor or PostgreSQL tests pass; the follow-up CI run is the validation gate.

## M5l-l — tenant-scoped operational snapshot

The application port `ReconciliationOperationalSnapshot` and PostgreSQL adapter provide a bounded aggregate read model for due backlog, oldest due time, retrying-run count and oldest retry failure time, active/expired leases, pending prepared pages, and PARTIAL/FAILED terminal runs. The REST endpoint `GET /api/v1/developer/api-products/artifact-reconciliation/operations` uses the existing `requireCanRead` authorization policy and trusted execution context. It contains no tenant ID, run IDs, lease tokens, object keys or provider payloads.

The PostgreSQL query executes through `ApiCatalogJdbcTransactionManager`, under tenant RLS and explicit tenant predicates. The timestamp supplied by trusted execution context is used consistently to classify due work and lease expiry. The endpoint is an operational read model only: it does not dispatch work, enumerate tenants, expose lease ownership, or replace host-level metrics aggregation. The host platform remains responsible for tenant iteration, global concurrency, rate limits and fairness. A PostgreSQL integration test verifies that counts and lease state are isolated between tenants.

## Remaining work

1. Wire the host platform tenant scheduler to call dispatchDue for authorized tenants, with global concurrency/rate limits owned by that host.
2. Add operational metrics/alerts for due backlog, retry age, lease contention/expiry, partial terminalization and pending prepared pages without tenant IDs as metric labels.
3. Extend end-to-end tests for tenant-dispatcher integration, concurrent tenant fairness, lease expiry races and operator resolution.

The current work provides read-only registry and storage adapters plus ledger/comparison primitives. It is not yet an operational end-to-end reconciliation job.


## M5l-m — bounded host tenant dispatch

The application module now includes `TenantReconciliationDispatchCoordinator`, a framework-neutral admission and lifecycle primitive for a host-owned tenant scheduler.

- The host resolves an authorized tenant execution context first, then submits that tenant and a dispatch closure. The coordinator does not discover tenants, query a tenant directory, construct identity/authorization context, or bypass RLS.
- Dispatch is FIFO across queued tenants. At most one invocation per tenant may be queued or active, preventing one tenant from filling the queue or running overlapping tenant batches.
- A configurable process-local concurrency limit bounds simultaneously active tenant dispatches. The pending queue is separately bounded; saturation fails explicitly with `DispatchBackpressureException` rather than silently dropping or accumulating work.
- Duplicate submissions for a tenant already queued or active fail explicitly. The host may submit that tenant again after its current invocation completes.
- `stopAccepting()` rejects new work while accepted work drains. `drained()` completes only after active and queued work has completed. The coordinator does not own or shut down host executors; the host should await drain before stopping its scheduler resources.
- `ArtifactReconciliationScheduler.dispatchDue` remains tenant-scoped and sequential, with bounded run batches and one-page worker invocations. The coordinator's concurrency cap applies to tenant batches, not provider requests or individual runs.

**Important deployment boundary:** the concurrency cap is local to one coordinator instance/process. It is not a cluster-wide quota when the host runs multiple replicas. If a platform-wide hard cap is required, the host must add distributed admission control (for example, a shared semaphore/queue) before submitting tenant work. Database lease expiry and fencing tokens continue to protect run ownership across replicas; local scheduling does not replace them.

The host owns per-tenant submission cadence/quotas, tenant authorization and tenant discovery. Operational metrics should aggregate queue depth, active dispatch count, rejected submissions and dispatch duration without tenant IDs, run IDs or worker-owner labels.

Tests cover FIFO admission under a concurrency bound, strict pending-queue backpressure, duplicate tenant rejection, and graceful drain after shutdown begins.
