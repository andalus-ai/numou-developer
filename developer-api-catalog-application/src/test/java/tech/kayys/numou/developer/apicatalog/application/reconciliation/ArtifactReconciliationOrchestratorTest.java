package tech.kayys.numou.developer.apicatalog.application.reconciliation;

import io.smallrye.mutiny.Uni;
import org.junit.jupiter.api.Test;
import tech.kayys.numou.developer.apicatalog.application.port.ApiArtifactRegistryInventory;
import tech.kayys.numou.developer.apicatalog.application.port.ApiArtifactStorageInventory;
import tech.kayys.numou.developer.apicatalog.application.port.ArtifactReconciliationLedger;
import tech.kayys.numou.foundation.domain.tenant.TenantId;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ArtifactReconciliationOrchestratorTest {
    private static final Instant NOW = Instant.parse("2026-12-17T00:00:00Z");
    private static final UUID PRODUCT = UUID.fromString("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb");
    private static final String DIGEST = "a".repeat(64);

    @Test
    void fullScanAlternatesIndependentSourcesAndStopsWhenBothAreComplete() {
        UUID runId = UUID.randomUUID();
        var first = new ArtifactReconciliationLedger.RunSnapshot(runId,
                ArtifactReconciliationLedger.ScanMode.FULL, ArtifactReconciliationLedger.RunState.RUNNING,
                1, null, null, false, false, null, 0, 0);
        var afterRegistry = new ArtifactReconciliationLedger.RunSnapshot(runId,
                ArtifactReconciliationLedger.ScanMode.FULL, ArtifactReconciliationLedger.RunState.RUNNING,
                2, "r-next", null, false, false, ArtifactReconciliationLedger.PageSource.REGISTRY, 1, 1);
        var registryDone = new ArtifactReconciliationLedger.RunSnapshot(runId,
                ArtifactReconciliationLedger.ScanMode.FULL, ArtifactReconciliationLedger.RunState.RUNNING,
                3, null, null, true, false, ArtifactReconciliationLedger.PageSource.REGISTRY, 2, 2);
        var allDone = new ArtifactReconciliationLedger.RunSnapshot(runId,
                ArtifactReconciliationLedger.ScanMode.FULL, ArtifactReconciliationLedger.RunState.RUNNING,
                4, null, null, true, true, ArtifactReconciliationLedger.PageSource.STORAGE, 3, 3);
        var orchestrator = new ArtifactReconciliationOrchestrator(new FakeRegistry(
                new ApiArtifactRegistryInventory.Page(List.of(), null)), new FakeStorage(),
                new FakeLedger(runId, ArtifactReconciliationLedger.ScanMode.FULL), new ArtifactReconciliationComparator());
        assertThat(orchestrator.nextSource(first)).isEqualTo(ArtifactReconciliationLedger.PageSource.REGISTRY);
        assertThat(orchestrator.nextSource(afterRegistry)).isEqualTo(ArtifactReconciliationLedger.PageSource.STORAGE);
        assertThat(orchestrator.nextSource(registryDone)).isEqualTo(ArtifactReconciliationLedger.PageSource.STORAGE);
        assertThat(orchestrator.nextSource(allDone)).isNull();
    }

    @Test
    void commitsOneBoundedRegistryPageAndFinishesOnlyAfterSourceExhaustion() {
        TenantId tenant = TenantId.generate();
        UUID runId = UUID.randomUUID();
        FakeLedger ledger = new FakeLedger(runId, ArtifactReconciliationLedger.ScanMode.REGISTRY_TO_STORAGE);
        FakeRegistry registry = new FakeRegistry(new ApiArtifactRegistryInventory.Page(
                List.of(new RegistryArtifactEntry(PRODUCT, "v1", "s3://api-catalog/a", DIGEST, 12L)), "cursor-2"));
        FakeStorage storage = new FakeStorage();
        var orchestrator = new ArtifactReconciliationOrchestrator(registry, storage, ledger,
                new ArtifactReconciliationComparator());

        var result = orchestrator.processNextPage(tenant, runId,
                ArtifactReconciliationLedger.PageSource.REGISTRY, 1, null,
                "registry-page-1", 100, NOW).await().indefinitely();

        assertThat(result.committedRevision()).isEqualTo(2);
        assertThat(result.nextCursor()).isEqualTo("cursor-2");
        assertThat(result.sourceComplete()).isFalse();
        assertThat(result.runState()).isEqualTo(ArtifactReconciliationLedger.RunState.RUNNING);
        assertThat(ledger.lastCommit.findings()).hasSize(1);
        assertThat(ledger.lastCommit.findings().iterator().next().findingType())
                .isEqualTo(ArtifactReconciliationFinding.FindingType.OBJECT_MISSING);
        assertThat(storage.headCalls.get()).isEqualTo(1);
        assertThat(ledger.finishCalls.get()).isZero();
    }

    @Test
    void terminalPageCompletesSingleSourceRun() {
        TenantId tenant = TenantId.generate();
        UUID runId = UUID.randomUUID();
        FakeLedger ledger = new FakeLedger(runId, ArtifactReconciliationLedger.ScanMode.STORAGE_TO_REGISTRY);
        FakeRegistry registry = new FakeRegistry(new ApiArtifactRegistryInventory.Page(List.of(), null));
        FakeStorage storage = new FakeStorage();
        storage.page = new ApiArtifactStorageInventory.Page(List.of(), null);
        var orchestrator = new ArtifactReconciliationOrchestrator(registry, storage, ledger,
                new ArtifactReconciliationComparator());

        var prepared = orchestrator.prepareNextPage(tenant, runId,
                ArtifactReconciliationLedger.PageSource.STORAGE, 1, null,
                "storage-page-1", 100, NOW).await().indefinitely();
        var result = orchestrator.commitPreparedPage(tenant, prepared).await().indefinitely();

        assertThat(result.sourceComplete()).isTrue();
        assertThat(result.runState()).isEqualTo(ArtifactReconciliationLedger.RunState.RUNNING);
        assertThat(ledger.lastCommit.sourceComplete()).isTrue();
        assertThat(ledger.finishCalls.get()).isZero();

        var completed = orchestrator.completeIfReady(tenant, runId, result.committedRevision(), NOW.plusSeconds(1))
                .await().indefinitely();
        assertThat(completed.state()).isEqualTo(ArtifactReconciliationLedger.RunState.COMPLETED);
        assertThat(ledger.finishCalls.get()).isEqualTo(1);
        assertThat(orchestrator.completeIfReady(tenant, runId, result.committedRevision(), NOW.plusSeconds(2))
                .await().indefinitely().state()).isEqualTo(ArtifactReconciliationLedger.RunState.COMPLETED);
        assertThat(ledger.finishCalls.get()).isEqualTo(1);

        var replay = orchestrator.commitPreparedPage(tenant, prepared).await().indefinitely();
        assertThat(replay.committedRevision()).isEqualTo(result.committedRevision());
        assertThat(replay.runState()).isEqualTo(ArtifactReconciliationLedger.RunState.COMPLETED);
        assertThat(replay.pagesInspected()).isEqualTo(1);
        assertThat(ledger.commitCalls.get()).isEqualTo(1);
    }

    @Test
    void providerFailureDoesNotCreateMissingFindingOrAdvanceLedger() {
        TenantId tenant = TenantId.generate();
        UUID runId = UUID.randomUUID();
        FakeLedger ledger = new FakeLedger(runId, ArtifactReconciliationLedger.ScanMode.REGISTRY_TO_STORAGE);
        FakeRegistry registry = new FakeRegistry(new ApiArtifactRegistryInventory.Page(
                List.of(new RegistryArtifactEntry(PRODUCT, "v1", "s3://api-catalog/a", DIGEST, 12L)), null));
        FakeStorage storage = new FakeStorage();
        storage.failure = new IllegalStateException("provider unavailable");
        var orchestrator = new ArtifactReconciliationOrchestrator(registry, storage, ledger,
                new ArtifactReconciliationComparator());

        assertThatThrownBy(() -> orchestrator.processNextPage(tenant, runId,
                ArtifactReconciliationLedger.PageSource.REGISTRY, 1, null,
                "registry-page-failed", 100, NOW).await().indefinitely())
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("provider unavailable");
        assertThat(ledger.commitCalls.get()).isZero();
        assertThat(ledger.snapshot.revision()).isEqualTo(1);
        assertThat(ledger.snapshot.pagesInspected()).isZero();
    }

    private static final class FakeRegistry implements ApiArtifactRegistryInventory {
        private final Page page;
        FakeRegistry(Page page) { this.page = page; }
        @Override public Uni<Page> inventory(TenantId tenant, int pageSize, String cursor) {
            return Uni.createFrom().item(page);
        }
        @Override public Uni<Set<String>> findRegisteredReferences(TenantId tenant, java.util.Collection<String> refs) {
            return Uni.createFrom().item(Set.of());
        }
    }

    private static final class FakeStorage implements ApiArtifactStorageInventory {
        private final AtomicInteger headCalls = new AtomicInteger();
        private Page page = new Page(List.of(), null);
        private RuntimeException failure;
        @Override public Uni<Page> inventory(TenantId tenant, int pageSize, String cursor) {
            return failure == null ? Uni.createFrom().item(page) : Uni.createFrom().failure(failure);
        }
        @Override public Uni<Optional<StorageArtifactEntry>> head(TenantId tenant, String reference) {
            headCalls.incrementAndGet();
            return failure == null ? Uni.createFrom().item(Optional.empty()) : Uni.createFrom().failure(failure);
        }
    }

    private static final class FakeLedger implements ArtifactReconciliationLedger {
        private RunSnapshot snapshot;
        private PageCommit lastCommit;
        private final AtomicInteger commitCalls = new AtomicInteger();
        private final AtomicInteger finishCalls = new AtomicInteger();
        private final Map<String, Long> receipts = new java.util.HashMap<>();
        FakeLedger(UUID runId, ScanMode mode) {
            snapshot = new RunSnapshot(runId, mode, RunState.RUNNING, 1,
                    null, null, false, false, null, 0, 0);
        }
        @Override public Uni<Void> start(TenantId tenant, RunStart run) { return Uni.createFrom().voidItem(); }
        @Override public Uni<RunSnapshot> find(TenantId tenant, UUID runId) {
            return Uni.createFrom().item(snapshot);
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


        @Override public Uni<ArtifactReconciliationLedger.WorkerLease> claimLease(TenantId tenant, UUID runId,
                String owner, UUID fencingToken, Instant now, Instant expiresAt) {
            return Uni.createFrom().failure(new UnsupportedOperationException("leases not used by this test"));
        }
        @Override public Uni<ArtifactReconciliationLedger.WorkerLease> renewLease(TenantId tenant, UUID runId,
                UUID fencingToken, Instant now, Instant expiresAt) {
            return Uni.createFrom().failure(new UnsupportedOperationException("leases not used by this test"));
        }
        @Override public Uni<Void> releaseLease(TenantId tenant, UUID runId, UUID fencingToken, Instant now) {
            return Uni.createFrom().failure(new UnsupportedOperationException("leases not used by this test"));
        }
        @Override public Uni<Long> commitPage(TenantId tenant, UUID fencingToken, PageCommit page) {
            return commitPage(tenant, page);
        }
        @Override public Uni<Long> commitPage(TenantId tenant, PageCommit page) {
            String receiptKey = page.source() + ":" + page.idempotencyKey();
            Long prior = receipts.get(receiptKey);
            if (prior != null) {
                return prior.equals(page.expectedRevision() + 1)
                        ? Uni.createFrom().item(prior)
                        : Uni.createFrom().failure(new IllegalArgumentException("receipt payload mismatch"));
            }
            if (snapshot.state() != RunState.RUNNING || snapshot.revision() != page.expectedRevision()) {
                return Uni.createFrom().failure(new IllegalStateException("optimistic revision conflict"));
            }
            commitCalls.incrementAndGet();
            lastCommit = page;
            snapshot = new RunSnapshot(snapshot.runId(), snapshot.scanMode(), snapshot.state(),
                    snapshot.revision() + 1,
                    page.source() == PageSource.REGISTRY ? page.continuationCursor() : snapshot.registryCursor(),
                    page.source() == PageSource.STORAGE ? page.continuationCursor() : snapshot.storageCursor(),
                    page.source() == PageSource.REGISTRY ? page.sourceComplete() : snapshot.registryComplete(),
                    page.source() == PageSource.STORAGE ? page.sourceComplete() : snapshot.storageComplete(),
                    page.source(), snapshot.pagesInspected() + 1,
                    snapshot.objectsInspected() + page.objectsInspected());
            receipts.put(receiptKey, snapshot.revision());
            return Uni.createFrom().item(snapshot.revision());
        }
        @Override public Uni<Void> finish(TenantId tenant, UUID runId, long expectedRevision,
                RunState terminalState, String failureCode, Instant completedAt, UUID fencingToken) {
            return finish(tenant, runId, expectedRevision, terminalState, failureCode, completedAt);
        }
        @Override public Uni<Void> finish(TenantId tenant, UUID runId, long expectedRevision,
                RunState terminalState, String failureCode, Instant completedAt) {
            finishCalls.incrementAndGet();
            snapshot = new RunSnapshot(snapshot.runId(), snapshot.scanMode(), terminalState,
                    snapshot.revision() + 1, snapshot.registryCursor(), snapshot.storageCursor(),
                    snapshot.registryComplete(), snapshot.storageComplete(), snapshot.lastPageSource(),
                    snapshot.pagesInspected(), snapshot.objectsInspected());
            return Uni.createFrom().voidItem();
        }
    }
}
