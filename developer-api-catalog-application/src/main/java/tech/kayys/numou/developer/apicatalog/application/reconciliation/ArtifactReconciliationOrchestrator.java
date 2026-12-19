package tech.kayys.numou.developer.apicatalog.application.reconciliation;

import io.smallrye.mutiny.Uni;
import tech.kayys.numou.developer.apicatalog.application.port.ApiArtifactRegistryInventory;
import tech.kayys.numou.developer.apicatalog.application.port.ApiArtifactStorageInventory;
import tech.kayys.numou.developer.apicatalog.application.port.ArtifactReconciliationLedger;
import tech.kayys.numou.developer.apicatalog.application.port.ArtifactReconciliationLedger.PageCommit;
import tech.kayys.numou.developer.apicatalog.application.port.ArtifactReconciliationLedger.PageSource;
import tech.kayys.numou.developer.apicatalog.application.port.ArtifactReconciliationLedger.RunSnapshot;
import tech.kayys.numou.developer.apicatalog.application.port.ArtifactReconciliationLedger.RunState;
import tech.kayys.numou.foundation.domain.tenant.TenantId;

import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

/**
 * Bounded, caller-driven reconciliation orchestration.
 *
 * Exactly one source page is read and committed per invocation. The caller supplies the
 * expected run revision, source cursor and stable idempotency key, and must reuse all three
 * after an ambiguous commit. Provider failures propagate and never become missing-object findings.
 */
public final class ArtifactReconciliationOrchestrator {
    public static final int MAX_PAGE_SIZE = 1000;

    public record StepResult(UUID runId, PageSource source, long committedRevision,
                             String nextCursor, boolean sourceComplete,
                             RunState runState, long pagesInspected, long objectsInspected) { }

    private final ApiArtifactRegistryInventory registry;
    private final ApiArtifactStorageInventory storage;
    private final ArtifactReconciliationLedger ledger;
    private final ArtifactReconciliationComparator comparator;

    public ArtifactReconciliationOrchestrator(ApiArtifactRegistryInventory registry,
            ApiArtifactStorageInventory storage, ArtifactReconciliationLedger ledger,
            ArtifactReconciliationComparator comparator) {
        this.registry = Objects.requireNonNull(registry, "registry");
        this.storage = Objects.requireNonNull(storage, "storage");
        this.ledger = Objects.requireNonNull(ledger, "ledger");
        this.comparator = Objects.requireNonNull(comparator, "comparator");
    }

    /** Selects the next source fairly for FULL scans; callers still supply the persisted cursor/revision. */
    public PageSource nextSource(RunSnapshot snapshot) {
        Objects.requireNonNull(snapshot, "snapshot");
        return switch (snapshot.scanMode()) {
            case REGISTRY_TO_STORAGE -> snapshot.registryComplete() ? null : PageSource.REGISTRY;
            case STORAGE_TO_REGISTRY -> snapshot.storageComplete() ? null : PageSource.STORAGE;
            case FULL -> {
                if (snapshot.registryComplete() && snapshot.storageComplete()) yield null;
                if (snapshot.registryComplete()) yield PageSource.STORAGE;
                if (snapshot.storageComplete()) yield PageSource.REGISTRY;
                yield snapshot.lastPageSource() == PageSource.REGISTRY ? PageSource.STORAGE : PageSource.REGISTRY;
            }
        };
    }

    public Uni<StepResult> processNextPage(TenantId tenant, UUID runId, PageSource source,
            long expectedRevision, String sourceCursor, String idempotencyKey,
            int pageSize, Instant observedAt) {
        return processNextPage(tenant, null, runId, source, expectedRevision, sourceCursor,
                idempotencyKey, pageSize, observedAt);
    }

    /** Lease-aware convenience path; durable callers should still persist PageCommit before committing. */
    public Uni<StepResult> processNextPage(TenantId tenant, UUID fencingToken, UUID runId, PageSource source,
            long expectedRevision, String sourceCursor, String idempotencyKey,
            int pageSize, Instant observedAt) {
        return prepareNextPage(tenant, runId, source, expectedRevision, sourceCursor,
                idempotencyKey, pageSize, observedAt)
                .flatMap(page -> commitPreparedPage(tenant, fencingToken, page));
    }

    /**
     * Reads and compares one page without committing it. A caller that needs crash-safe
     * ambiguous-commit recovery should durably retain this immutable PageCommit before
     * calling commitPreparedPage.
     */
    public Uni<PageCommit> prepareNextPage(TenantId tenant, UUID runId, PageSource source,
            long expectedRevision, String sourceCursor, String idempotencyKey,
            int pageSize, Instant observedAt) {
        Objects.requireNonNull(tenant, "tenant");
        Objects.requireNonNull(runId, "runId");
        Objects.requireNonNull(source, "source");
        Objects.requireNonNull(idempotencyKey, "idempotencyKey");
        Objects.requireNonNull(observedAt, "observedAt");
        if (expectedRevision < 1 || pageSize < 1 || pageSize > MAX_PAGE_SIZE
                || idempotencyKey.isBlank() || idempotencyKey.length() > 160
                || (sourceCursor != null && sourceCursor.length() > 8192)) {
            return Uni.createFrom().failure(new IllegalArgumentException("Invalid reconciliation page request"));
        }

        return ledger.find(tenant, runId).flatMap(snapshot -> {
            if (snapshot.state() != RunState.RUNNING || snapshot.revision() != expectedRevision) {
                return Uni.createFrom().failure(new IllegalStateException("Run state or revision changed; reload before preparing a page"));
            }
            if (!supports(snapshot.scanMode(), source)) {
                return Uni.createFrom().failure(new IllegalArgumentException("Page source is not enabled for this scan mode"));
            }
            String persistedCursor = source == PageSource.REGISTRY
                    ? snapshot.registryCursor() : snapshot.storageCursor();
            boolean complete = source == PageSource.REGISTRY
                    ? snapshot.registryComplete() : snapshot.storageComplete();
            if (!Objects.equals(sourceCursor, persistedCursor)) {
                return Uni.createFrom().failure(new IllegalArgumentException("Source cursor does not match persisted progress"));
            }
            if (complete) {
                return Uni.createFrom().failure(new IllegalStateException("Reconciliation source is already complete"));
            }
            return source == PageSource.REGISTRY
                    ? registryPage(tenant, runId, sourceCursor, pageSize, expectedRevision, idempotencyKey, observedAt)
                    : storagePage(tenant, runId, sourceCursor, pageSize, expectedRevision, idempotencyKey, observedAt);
        });
    }

    /**
     * Commits a previously prepared page. Replaying the exact same PageCommit is safe even
     * after another source advanced the run or the run was terminalized, because the ledger
     * checks its durable receipt before applying the optimistic state/revision guard.
     */
    public Uni<StepResult> commitPreparedPage(TenantId tenant, PageCommit page) {
        return commitPreparedPage(tenant, null, page);
    }

    /** Commits under a claimed lease; the fencing token is checked atomically with cursor advancement. */
    public Uni<StepResult> commitPreparedPage(TenantId tenant, UUID fencingToken, PageCommit page) {
        Objects.requireNonNull(tenant, "tenant");
        Objects.requireNonNull(page, "page");
        return ledger.find(tenant, page.runId()).flatMap(snapshot -> {
            if (!supports(snapshot.scanMode(), page.source())) {
                return Uni.createFrom().failure(new IllegalArgumentException("Page source is not enabled for this scan mode"));
            }
            if (page.expectedRevision() > snapshot.revision()) {
                return Uni.createFrom().failure(new IllegalArgumentException("Expected revision is ahead of the persisted run"));
            }
            if (page.expectedRevision() == snapshot.revision()) {
                if (snapshot.state() != RunState.RUNNING) {
                    return Uni.createFrom().failure(new IllegalStateException("Reconciliation run is not RUNNING"));
                }
                String persistedCursor = page.source() == PageSource.REGISTRY
                        ? snapshot.registryCursor() : snapshot.storageCursor();
                boolean complete = page.source() == PageSource.REGISTRY
                        ? snapshot.registryComplete() : snapshot.storageComplete();
                if (!Objects.equals(page.sourceCursor(), persistedCursor)) {
                    return Uni.createFrom().failure(new IllegalArgumentException("Prepared page cursor is stale"));
                }
                if (complete) {
                    return Uni.createFrom().failure(new IllegalStateException("Reconciliation source is already complete"));
                }
            }
            return ledger.commitPage(tenant, fencingToken, page).flatMap(revision ->
                    ledger.find(tenant, page.runId()).map(afterCommit ->
                            new StepResult(page.runId(), page.source(), revision,
                                    page.source() == PageSource.REGISTRY ? afterCommit.registryCursor() : afterCommit.storageCursor(),
                                    page.source() == PageSource.REGISTRY ? afterCommit.registryComplete() : afterCommit.storageComplete(),
                                    afterCommit.state(), afterCommit.pagesInspected(), afterCommit.objectsInspected())));
        });
    }

    /**
     * Completes a run only after every required source has committed its terminal page.
     * Kept separate from page commit so a lost response can replay its receipt before
     * the run becomes terminal.
     */
    public Uni<RunSnapshot> completeIfReady(TenantId tenant, UUID runId,
                                             long expectedRevision, Instant completedAt) {
        return completeIfReady(tenant, runId, expectedRevision, completedAt, null);
    }

    public Uni<RunSnapshot> completeIfReady(TenantId tenant, UUID runId,
                                             long expectedRevision, Instant completedAt, UUID fencingToken) {
        return ledger.find(tenant, runId).flatMap(snapshot -> {
            if (snapshot.state() == RunState.COMPLETED && snapshot.completeForMode()) {
                return Uni.createFrom().item(snapshot);
            }
            if (snapshot.state() != RunState.RUNNING || snapshot.revision() != expectedRevision) {
                return Uni.createFrom().failure(new IllegalStateException("Run state or revision changed; reload before completion"));
            }
            if (!snapshot.completeForMode()) {
                return Uni.createFrom().failure(new IllegalStateException("Required reconciliation sources are not complete"));
            }
            return ledger.finish(tenant, runId, expectedRevision, RunState.COMPLETED, null, completedAt, fencingToken)
                    .flatMap(ignored -> ledger.find(tenant, runId));
        });
    }

    /** Explicitly ends a non-complete run; partial requires at least one committed page. */
    public Uni<Void> terminate(TenantId tenant, UUID runId, long expectedRevision,
                               RunState terminalState, String failureCode, Instant completedAt) {
        return terminate(tenant, runId, expectedRevision, terminalState, failureCode, completedAt, null);
    }

    public Uni<Void> terminate(TenantId tenant, UUID runId, long expectedRevision,
                               RunState terminalState, String failureCode, Instant completedAt, UUID fencingToken) {
        if (terminalState != RunState.PARTIAL && terminalState != RunState.FAILED
                && terminalState != RunState.CANCELLED) {
            return Uni.createFrom().failure(new IllegalArgumentException("Only PARTIAL, FAILED or CANCELLED termination is allowed"));
        }
        return ledger.find(tenant, runId).flatMap(snapshot -> {
            if (snapshot.state() != RunState.RUNNING || snapshot.revision() != expectedRevision) {
                return Uni.createFrom().failure(new IllegalStateException("Run state or revision changed; reload before termination"));
            }
            if (terminalState == RunState.PARTIAL && snapshot.pagesInspected() == 0) {
                return Uni.createFrom().failure(new IllegalArgumentException("A PARTIAL run must contain committed page evidence"));
            }
            return ledger.finish(tenant, runId, expectedRevision, terminalState, failureCode, completedAt, fencingToken);
        });
    }

    private Uni<PageCommit> registryPage(TenantId tenant, UUID runId, String cursor, int pageSize,
            long revision, String idempotencyKey, Instant observedAt) {
        return registry.inventory(tenant, pageSize, cursor).flatMap(page -> {
            if (page.artifacts().size() > pageSize) {
                return Uni.createFrom().failure(new IllegalStateException("Registry inventory exceeded the requested page size"));
            }
            return headSequentially(tenant, page.artifacts(), 0, new HashMap<>()).map(heads -> {
                    List<ArtifactReconciliationFinding> findings = comparator.compare(tenant.value(),
                            page.artifacts(), heads, List.of(), java.util.Set.of());
                    return new PageCommit(runId, revision, PageSource.REGISTRY, idempotencyKey,
                            cursor, page.continuationCursor(), page.continuationCursor() == null,
                            page.artifacts().size(), findings, observedAt);
                });
        });
    }

    private Uni<Map<String, StorageArtifactEntry>> headSequentially(TenantId tenant,
            List<RegistryArtifactEntry> entries, int index, Map<String, StorageArtifactEntry> found) {
        if (index >= entries.size()) return Uni.createFrom().item(Map.copyOf(found));
        RegistryArtifactEntry expected = entries.get(index);
        return storage.head(tenant, expected.artifactReference()).flatMap(optional -> {
            optional.ifPresent(value -> found.put(expected.artifactReference(), value));
            return headSequentially(tenant, entries, index + 1, found);
        });
    }

    private Uni<PageCommit> storagePage(TenantId tenant, UUID runId, String cursor, int pageSize,
            long revision, String idempotencyKey, Instant observedAt) {
        return storage.inventory(tenant, pageSize, cursor).flatMap(page -> {
            if (page.objects().size() > pageSize) {
                return Uni.createFrom().failure(new IllegalStateException("Storage inventory exceeded the requested page size"));
            }
            List<String> references = page.objects().stream().map(StorageArtifactEntry::artifactReference).toList();
            return registry.findRegisteredReferences(tenant, references).map(registered -> {
                List<ArtifactReconciliationFinding> findings = comparator.compare(tenant.value(),
                        List.of(), Map.of(), page.objects(), registered);
                return new PageCommit(runId, revision, PageSource.STORAGE, idempotencyKey,
                        cursor, page.continuationCursor(), page.continuationCursor() == null,
                        page.objects().size(), findings, observedAt);
            });
        });
    }

    private static boolean supports(ArtifactReconciliationLedger.ScanMode mode, PageSource source) {
        return mode == ArtifactReconciliationLedger.ScanMode.FULL
                || (mode == ArtifactReconciliationLedger.ScanMode.REGISTRY_TO_STORAGE && source == PageSource.REGISTRY)
                || (mode == ArtifactReconciliationLedger.ScanMode.STORAGE_TO_REGISTRY && source == PageSource.STORAGE);
    }
}
