package tech.kayys.numou.developer.apicatalog.application.reconciliation;

import io.smallrye.mutiny.Uni;
import tech.kayys.numou.developer.apicatalog.application.port.ArtifactReconciliationLedger;
import tech.kayys.numou.developer.apicatalog.application.port.ArtifactReconciliationLedger.ScheduledRun;
import tech.kayys.numou.foundation.domain.tenant.TenantId;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

/**
 * Tenant-scoped bounded dispatcher. A platform tenant scheduler calls dispatchDue once for
 * each tenant it is authorized to process; this class never discovers or enumerates tenants.
 */
public final class ArtifactReconciliationScheduler {
    public static final int MAX_BATCH_SIZE = 50;

    public record DispatchItem(UUID runId, boolean pageCommitted, boolean recoveredPreparedPage,
                               String failureCode) { }
    public record DispatchResult(int considered, int committed, int failed, List<DispatchItem> items) {
        public DispatchResult { items = List.copyOf(items); }
    }

    private final ArtifactReconciliationLedger ledger;
    private final ArtifactReconciliationWorker worker;
    private final Clock clock;

    public ArtifactReconciliationScheduler(ArtifactReconciliationLedger ledger,
                                           ArtifactReconciliationWorker worker) {
        this(ledger, worker, Clock.systemUTC());
    }

    public ArtifactReconciliationScheduler(ArtifactReconciliationLedger ledger,
                                           ArtifactReconciliationWorker worker, Clock clock) {
        this.ledger = Objects.requireNonNull(ledger);
        this.worker = Objects.requireNonNull(worker);
        this.clock = Objects.requireNonNull(clock);
    }

    public Uni<DispatchResult> dispatchDue(TenantId tenant, String owner, Instant now,
            Duration leaseDuration, int pageSize, int maxRuns) {
        if (tenant == null || owner == null || owner.isBlank() || owner.length() > 120 || now == null
                || leaseDuration == null || leaseDuration.isNegative() || leaseDuration.isZero()
                || leaseDuration.compareTo(Duration.ofMinutes(5)) > 0
                || pageSize < 1 || pageSize > ArtifactReconciliationOrchestrator.MAX_PAGE_SIZE
                || maxRuns < 1 || maxRuns > MAX_BATCH_SIZE) {
            return Uni.createFrom().failure(new IllegalArgumentException("Invalid reconciliation dispatch request"));
        }
        return ledger.findDueRuns(tenant, now, maxRuns)
                .flatMap(due -> dispatchSequential(tenant, owner, now, leaseDuration, pageSize,
                        due, 0, new ArrayList<>()));
    }

    private Uni<DispatchResult> dispatchSequential(TenantId tenant, String owner, Instant now,
            Duration leaseDuration, int pageSize, List<ScheduledRun> due, int index,
            List<DispatchItem> items) {
        if (index >= due.size()) {
            int committed = (int) items.stream().filter(DispatchItem::pageCommitted).count();
            int failed = (int) items.stream().filter(item -> item.failureCode() != null).count();
            return Uni.createFrom().item(new DispatchResult(items.size(), committed, failed, items));
        }

        ScheduledRun candidate = due.get(index);
        String workerOwner = owner + ":" + candidate.runId();
        // A bounded batch may take longer than one lease interval. Obtain a fresh instant
        // for each claim rather than reusing the batch-selection timestamp.
        Instant workerNow = clock.instant();
        return worker.runOnePage(tenant, candidate.runId(), workerOwner, workerNow, leaseDuration, pageSize)
                .map(result -> new DispatchItem(candidate.runId(), result.pageCommitted(),
                        result.recoveredPreparedPage(), null))
                .onFailure().recoverWithItem(failure ->
                        new DispatchItem(candidate.runId(), false, false, safeFailureCode(failure)))
                .flatMap(item -> {
                    items.add(item);
                    return dispatchSequential(tenant, owner, now, leaseDuration, pageSize, due, index + 1, items);
                });
    }

    private static String safeFailureCode(Throwable failure) {
        String name = failure.getClass().getSimpleName();
        if (name == null || name.isBlank()) name = "RECONCILIATION_FAILURE";
        String code = name.replaceAll("([a-z])([A-Z])", "$1_$2")
                .toUpperCase(java.util.Locale.ROOT).replaceAll("[^A-Z0-9_]", "_");
        return code.length() <= 120 ? code : code.substring(0, 120);
    }
}
