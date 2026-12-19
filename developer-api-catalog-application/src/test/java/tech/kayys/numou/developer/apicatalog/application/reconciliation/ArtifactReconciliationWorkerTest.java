package tech.kayys.numou.developer.apicatalog.application.reconciliation;

import io.smallrye.mutiny.Uni;
import org.junit.jupiter.api.Test;
import tech.kayys.numou.developer.apicatalog.application.port.ApiArtifactRegistryInventory;
import tech.kayys.numou.developer.apicatalog.application.port.ApiArtifactStorageInventory;
import tech.kayys.numou.developer.apicatalog.application.port.ArtifactReconciliationLedger;
import tech.kayys.numou.developer.apicatalog.application.port.PreparedReconciliationPageStore;
import tech.kayys.numou.foundation.domain.tenant.TenantId;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class ArtifactReconciliationWorkerTest {
    private static final Instant NOW = Instant.parse("2026-12-19T00:00:00Z");

    @Test
    void takeoverReusesPendingPageWithoutCallingProvidersAndRebasesOnlyRevision() {
        TenantId tenant = TenantId.generate();
        UUID runId = UUID.randomUUID();
        var ledger = new LeaseLedger(runId);
        var prepared = new PendingStore(new ArtifactReconciliationLedger.PageCommit(
                runId, 1, ArtifactReconciliationLedger.PageSource.STORAGE, "stable-page-key",
                null, "cursor-after-page", false, 3, List.of(), NOW));
        var orchestrator = new ArtifactReconciliationOrchestrator(
                new NoCallRegistry(), new NoCallStorage(), ledger, new ArtifactReconciliationComparator());
        var worker = new ArtifactReconciliationWorker(ledger, prepared, orchestrator);

        var result = worker.runOnePage(tenant, runId, "worker-recovery", NOW,
                Duration.ofSeconds(45), 100).await().indefinitely();

        assertThat(result.recoveredPreparedPage()).isTrue();
        assertThat(result.pageCommitted()).isTrue();
        assertThat(prepared.saveCalls).isZero();
        assertThat(ledger.committedPage).isNotNull();
        assertThat(ledger.committedPage.expectedRevision()).isEqualTo(2);
        assertThat(ledger.committedPage.idempotencyKey()).isEqualTo("stable-page-key");
        assertThat(ledger.committedToken).isEqualTo(ledger.claimedToken);
        assertThat(ledger.releaseCalls).isEqualTo(1);
        assertThat(result.run().revision()).isEqualTo(4);
        assertThat(result.run().storageCursor()).isEqualTo("cursor-after-page");
    }


    @Test
    void tenantSchedulerDispatchesOnlyTheDueBatchAndCommitsOnePagePerRun() {
        TenantId tenant = TenantId.generate();
        UUID runId = UUID.randomUUID();
        var ledger = new LeaseLedger(runId);
        var prepared = new PendingStore(new ArtifactReconciliationLedger.PageCommit(
                runId, 1, ArtifactReconciliationLedger.PageSource.STORAGE, "scheduler-page-key",
                null, "scheduler-cursor", false, 1, List.of(), NOW));
        var orchestrator = new ArtifactReconciliationOrchestrator(
                new NoCallRegistry(), new NoCallStorage(), ledger, new ArtifactReconciliationComparator());
        var worker = new ArtifactReconciliationWorker(ledger, prepared, orchestrator,
                new ReconciliationRetryPolicy(), Clock.fixed(NOW, ZoneOffset.UTC));
        var scheduler = new ArtifactReconciliationScheduler(ledger, worker,
                Clock.fixed(NOW, ZoneOffset.UTC));

        var result = scheduler.dispatchDue(tenant, "tenant-dispatcher", NOW,
                Duration.ofSeconds(45), 100, 10).await().indefinitely();

        assertThat(result.considered()).isEqualTo(1);
        assertThat(result.committed()).isEqualTo(1);
        assertThat(result.failed()).isZero();
        assertThat(result.items()).hasSize(1);
        assertThat(result.items().getFirst().runId()).isEqualTo(runId);
        assertThat(ledger.committedPage.idempotencyKey()).isEqualTo("scheduler-page-key");
        assertThat(ledger.releaseCalls).isEqualTo(1);
    }

    private static final class PendingStore implements PreparedReconciliationPageStore {
        private final ArtifactReconciliationLedger.PageCommit pending;
        private int saveCalls;
        private PendingStore(ArtifactReconciliationLedger.PageCommit pending) { this.pending = pending; }
        @Override public Uni<Void> save(TenantId tenant, UUID fencingToken, ArtifactReconciliationLedger.PageCommit page) {
            saveCalls++;
            return Uni.createFrom().voidItem();
        }
        @Override public Uni<Optional<ArtifactReconciliationLedger.PageCommit>> findPending(TenantId tenant, UUID runId) {
            return Uni.createFrom().item(Optional.of(pending));
        }
    }

    private static final class NoCallRegistry implements ApiArtifactRegistryInventory {
        @Override public Uni<ApiArtifactRegistryInventory.Page> inventory(TenantId tenant, int pageSize, String cursor) {
            return Uni.createFrom().failure(new AssertionError("registry must not be re-fetched"));
        }
        @Override public Uni<Set<String>> findRegisteredReferences(TenantId tenant, java.util.Collection<String> refs) {
            return Uni.createFrom().failure(new AssertionError("registry membership must not be re-fetched"));
        }
    }

    private static final class NoCallStorage implements ApiArtifactStorageInventory {
        @Override public Uni<ApiArtifactStorageInventory.Page> inventory(TenantId tenant, int pageSize, String cursor) {
            return Uni.createFrom().failure(new AssertionError("storage must not be re-fetched"));
        }
        @Override public Uni<java.util.Optional<StorageArtifactEntry>> head(TenantId tenant, String reference) {
            return Uni.createFrom().failure(new AssertionError("storage HEAD must not be re-fetched"));
        }
    }

    private static final class LeaseLedger implements ArtifactReconciliationLedger {
        private RunSnapshot snapshot;
        private UUID claimedToken;
        private UUID committedToken;
        private PageCommit committedPage;
        private int releaseCalls;

        private LeaseLedger(UUID runId) {
            snapshot = new RunSnapshot(runId, ScanMode.STORAGE_TO_REGISTRY, RunState.RUNNING,
                    1, null, null, false, false, null, 0, 0);
        }
        @Override public Uni<Void> start(TenantId tenant, RunStart run) { return Uni.createFrom().voidItem(); }
        @Override public Uni<RunSnapshot> find(TenantId tenant, UUID runId) { return Uni.createFrom().item(snapshot); }
        @Override public Uni<List<ScheduledRun>> findDueRuns(TenantId tenant, Instant now, int limit) {
            return Uni.createFrom().item(List.of(new ScheduledRun(snapshot.runId(), NOW, 0)));
        }

        @Override public Uni<ArtifactReconciliationLedger.RunPage> listRuns(TenantId tenant, int page, int size) {
            return Uni.createFrom().failure(new UnsupportedOperationException("not used by this test"));
        }
        @Override public Uni<ArtifactReconciliationLedger.FindingPage> listFindings(TenantId tenant, UUID runId,
                String resolutionState, int page, int size) {
            return Uni.createFrom().failure(new UnsupportedOperationException("not used by this test"));
        }
        @Override public Uni<Void> updateFindingDisposition(TenantId tenant, UUID findingId,
                ArtifactReconciliationLedger.FindingDisposition disposition, String actorReference,
                String reason, Instant occurredAt) {
            return Uni.createFrom().voidItem();
        }

        @Override public Uni<WorkerLease> claimLease(TenantId tenant, UUID runId, String owner,
                UUID fencingToken, Instant now, Instant expiresAt) {
            claimedToken = fencingToken;
            snapshot = new RunSnapshot(snapshot.runId(), snapshot.scanMode(), snapshot.state(),
                    snapshot.revision() + 1, snapshot.registryCursor(), snapshot.storageCursor(),
                    snapshot.registryComplete(), snapshot.storageComplete(), snapshot.lastPageSource(),
                    snapshot.pagesInspected(), snapshot.objectsInspected());
            return Uni.createFrom().item(new WorkerLease(runId, owner, fencingToken, expiresAt, snapshot.revision()));
        }
        @Override public Uni<WorkerLease> renewLease(TenantId tenant, UUID runId, UUID fencingToken,
                Instant now, Instant expiresAt) {
            return Uni.createFrom().failure(new UnsupportedOperationException());
        }
        @Override public Uni<Void> releaseLease(TenantId tenant, UUID runId, UUID fencingToken, Instant now) {
            assertThat(fencingToken).isEqualTo(claimedToken);
            releaseCalls++;
            snapshot = new RunSnapshot(snapshot.runId(), snapshot.scanMode(), snapshot.state(),
                    snapshot.revision() + 1, snapshot.registryCursor(), snapshot.storageCursor(),
                    snapshot.registryComplete(), snapshot.storageComplete(), snapshot.lastPageSource(),
                    snapshot.pagesInspected(), snapshot.objectsInspected());
            return Uni.createFrom().voidItem();
        }
        @Override public Uni<Long> commitPage(TenantId tenant, PageCommit page) {
            return Uni.createFrom().failure(new AssertionError("unfenced commit must not be used"));
        }
        @Override public Uni<Long> commitPage(TenantId tenant, UUID fencingToken, PageCommit page) {
            assertThat(fencingToken).isEqualTo(claimedToken);
            assertThat(page.expectedRevision()).isEqualTo(snapshot.revision());
            committedToken = fencingToken;
            committedPage = page;
            snapshot = new RunSnapshot(snapshot.runId(), snapshot.scanMode(), snapshot.state(),
                    snapshot.revision() + 1, snapshot.registryCursor(), page.continuationCursor(),
                    snapshot.registryComplete(), page.sourceComplete(), page.source(),
                    snapshot.pagesInspected() + 1, snapshot.objectsInspected() + page.objectsInspected());
            return Uni.createFrom().item(snapshot.revision());
        }
        @Override public Uni<Void> finish(TenantId tenant, UUID runId, long expectedRevision,
                RunState terminalState, String failureCode, Instant completedAt) {
            return Uni.createFrom().failure(new UnsupportedOperationException());
        }
        @Override public Uni<Void> finish(TenantId tenant, UUID runId, long expectedRevision,
                RunState terminalState, String failureCode, Instant completedAt, UUID fencingToken) {
            return Uni.createFrom().failure(new UnsupportedOperationException());
        }
    }
}
