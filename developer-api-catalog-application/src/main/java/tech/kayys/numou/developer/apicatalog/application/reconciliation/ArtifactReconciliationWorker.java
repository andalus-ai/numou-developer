package tech.kayys.numou.developer.apicatalog.application.reconciliation;

import io.smallrye.mutiny.Uni;
import tech.kayys.numou.developer.apicatalog.application.port.ArtifactReconciliationLedger;
import tech.kayys.numou.developer.apicatalog.application.port.ArtifactReconciliationLedger.PageCommit;
import tech.kayys.numou.developer.apicatalog.application.port.ArtifactReconciliationLedger.RunSnapshot;
import tech.kayys.numou.developer.apicatalog.application.port.ArtifactReconciliationLedger.RunState;
import tech.kayys.numou.developer.apicatalog.application.port.PreparedReconciliationPageStore;
import tech.kayys.numou.foundation.domain.tenant.TenantId;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

/**
 * Tenant-scoped, one-page worker entry point. The scheduler/tenant dispatcher invokes this
 * service with an already-authorized tenant and run; this service never enumerates tenants.
 */
public final class ArtifactReconciliationWorker {
    public record WorkResult(RunSnapshot run, boolean pageCommitted, boolean recoveredPreparedPage) { }

    private static final Duration MAX_LEASE = Duration.ofMinutes(5);
    private final ArtifactReconciliationLedger ledger;
    private final PreparedReconciliationPageStore preparedPages;
    private final ArtifactReconciliationOrchestrator orchestrator;
    private final ReconciliationRetryPolicy retryPolicy;
    private final Clock clock;

    public ArtifactReconciliationWorker(ArtifactReconciliationLedger ledger,
            PreparedReconciliationPageStore preparedPages,
            ArtifactReconciliationOrchestrator orchestrator) {
        this(ledger, preparedPages, orchestrator, new ReconciliationRetryPolicy(), Clock.systemUTC());
    }

    public ArtifactReconciliationWorker(ArtifactReconciliationLedger ledger,
            PreparedReconciliationPageStore preparedPages,
            ArtifactReconciliationOrchestrator orchestrator,
            ReconciliationRetryPolicy retryPolicy) {
        this(ledger, preparedPages, orchestrator, retryPolicy, Clock.systemUTC());
    }

    public ArtifactReconciliationWorker(ArtifactReconciliationLedger ledger,
            PreparedReconciliationPageStore preparedPages,
            ArtifactReconciliationOrchestrator orchestrator,
            ReconciliationRetryPolicy retryPolicy, Clock clock) {
        this.ledger = Objects.requireNonNull(ledger);
        this.preparedPages = Objects.requireNonNull(preparedPages);
        this.orchestrator = Objects.requireNonNull(orchestrator);
        this.retryPolicy = Objects.requireNonNull(retryPolicy);
        this.clock = Objects.requireNonNull(clock);
    }

    /**
     * Claims a fenced lease, recovers a durable pending page or prepares exactly one new page,
     * commits it, and releases the lease. A crashed worker leaves its page in the write-ahead
     * store; a later lease holder reuses its source/key/evidence and rebases only expectedRevision.
     */
    public Uni<WorkResult> runOnePage(TenantId tenant, UUID runId, String owner,
            Instant now, Duration leaseDuration, int pageSize) {
        Objects.requireNonNull(tenant);
        Objects.requireNonNull(runId);
        Objects.requireNonNull(now);
        if (owner == null || owner.isBlank() || owner.length() > 160
                || leaseDuration == null || leaseDuration.isNegative() || leaseDuration.isZero()
                || leaseDuration.compareTo(MAX_LEASE) > 0 || pageSize < 1
                || pageSize > ArtifactReconciliationOrchestrator.MAX_PAGE_SIZE) {
            return Uni.createFrom().failure(new IllegalArgumentException("Invalid reconciliation worker request"));
        }

        UUID token = UUID.randomUUID();
        return ledger.claimLease(tenant, runId, owner, token, now, now.plus(leaseDuration))
                .flatMap(lease -> ledger.find(tenant, runId).flatMap(snapshot -> {
                    if (snapshot.state() != RunState.RUNNING) {
                        return Uni.createFrom().item(new WorkResult(snapshot, false, false));
                    }
                    if (snapshot.completeForMode()) {
                        return orchestrator.completeIfReady(tenant, runId, snapshot.revision(),
                                        clock.instant(), token)
                                .map(completed -> new WorkResult(completed, false, false));
                    }
                    return preparedPages.findPending(tenant, runId).flatMap(pending -> {
                        if (pending.isPresent()) {
                            PageCommit recovered = rebase(pending.get(), snapshot.revision());
                            return orchestrator.commitPreparedPage(tenant, token, recovered)
                                    .flatMap(ignored -> finishOrRelease(tenant, runId, token, true, true));
                        }
                        var source = orchestrator.nextSource(snapshot);
                        if (source == null) {
                            return Uni.createFrom().failure(new IllegalStateException(
                                    "No source is selectable for an incomplete reconciliation run"));
                        }
                        String cursor = source == ArtifactReconciliationLedger.PageSource.REGISTRY
                                ? snapshot.registryCursor() : snapshot.storageCursor();
                        String key = UUID.randomUUID().toString();
                        return orchestrator.prepareNextPage(tenant, runId, source, snapshot.revision(),
                                        cursor, key, pageSize, now)
                                .flatMap(page -> preparedPages.save(tenant, token, page).replaceWith(page))
                                .flatMap(page -> orchestrator.commitPreparedPage(tenant, token, page))
                                .flatMap(ignored -> finishOrRelease(tenant, runId, token, true, false));
                    });
                }).onFailure().recoverWithUni(failure ->
                        ledger.findRetryState(tenant, runId)
                                .flatMap(retryState -> {
                                    Instant failedAt = clock.instant();
                                    var decision = retryPolicy.decide(runId, retryState.consecutiveFailures(),
                                            failure, failedAt);
                                    return ledger.recordFailure(tenant, runId, token, decision.failureCode(),
                                            decision.retryAt(), decision.terminal(), failedAt);
                                })
                                .onFailure().recoverWithNull()
                                .chain(() -> Uni.createFrom().failure(failure))));
    }

    private Uni<WorkResult> finishOrRelease(TenantId tenant, UUID runId, UUID token,
            boolean committed, boolean recovered) {
        return ledger.recordSuccess(tenant, runId, token, clock.instant())
                .chain(() -> ledger.find(tenant, runId)).flatMap(snapshot -> {
            if (snapshot.state() == RunState.RUNNING && snapshot.completeForMode()) {
                return orchestrator.completeIfReady(tenant, runId, snapshot.revision(), clock.instant(), token)
                        .map(done -> new WorkResult(done, committed, recovered));
            }
            if (snapshot.state() == RunState.RUNNING) {
                return ledger.releaseLease(tenant, runId, token, clock.instant())
                        .chain(() -> ledger.find(tenant, runId))
                        .map(afterRelease -> new WorkResult(afterRelease, committed, recovered));
            }
            return Uni.createFrom().item(new WorkResult(snapshot, committed, recovered));
        });
    }

    private static PageCommit rebase(PageCommit page, long currentRevision) {
        return new PageCommit(page.runId(), currentRevision, page.source(), page.idempotencyKey(),
                page.sourceCursor(), page.continuationCursor(), page.sourceComplete(),
                page.objectsInspected(), page.findings(), page.observedAt());
    }
}
