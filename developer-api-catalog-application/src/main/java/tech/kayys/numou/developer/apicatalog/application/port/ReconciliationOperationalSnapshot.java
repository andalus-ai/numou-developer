package tech.kayys.numou.developer.apicatalog.application.port;

import io.smallrye.mutiny.Uni;
import tech.kayys.numou.foundation.domain.tenant.TenantId;

import java.time.Instant;

/** Tenant-local operational counters; intentionally contains no tenant identifiers or provider payloads. */
public interface ReconciliationOperationalSnapshot {
    record Snapshot(
            Instant capturedAt,
            long dueRunCount,
            Instant oldestDueAt,
            long retryingRunCount,
            Instant oldestRetryFailureAt,
            long activeLeaseCount,
            long expiredLeaseCount,
            long pendingPreparedPageCount,
            long partialRunCount,
            long failedRunCount) {
        public Snapshot {
            if (capturedAt == null || dueRunCount < 0 || retryingRunCount < 0
                    || activeLeaseCount < 0 || expiredLeaseCount < 0
                    || pendingPreparedPageCount < 0 || partialRunCount < 0 || failedRunCount < 0) {
                throw new IllegalArgumentException("Invalid reconciliation operational snapshot");
            }
        }
    }

    Uni<Snapshot> capture(TenantId tenant, Instant capturedAt);
}
