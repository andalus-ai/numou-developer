package tech.kayys.numou.developer.apicatalog.application.port;

import io.smallrye.mutiny.Uni;
import tech.kayys.numou.developer.apicatalog.application.reconciliation.ArtifactReconciliationFinding;
import tech.kayys.numou.foundation.domain.tenant.TenantId;

import java.time.Instant;
import java.util.Collection;
import java.util.UUID;

/** Persistence boundary for durable, read-only API artifact reconciliation. */
public interface ArtifactReconciliationLedger {
    enum ScanMode { REGISTRY_TO_STORAGE, STORAGE_TO_REGISTRY, FULL }
    enum RunState { RUNNING, COMPLETED, PARTIAL, FAILED, CANCELLED }

    record RunStart(UUID runId, ScanMode scanMode, String actorReference,
                    String correlationId, Instant startedAt) {
        public RunStart {
            if (runId == null || scanMode == null || startedAt == null
                    || actorReference == null || actorReference.isBlank() || actorReference.length() > 160
                    || (correlationId != null && correlationId.length() > 160)) {
                throw new IllegalArgumentException("Invalid reconciliation run start");
            }
        }
    }

    record PageCommit(UUID runId, long expectedRevision, String continuationCursor,
                      long objectsInspected, Collection<ArtifactReconciliationFinding> findings,
                      Instant observedAt) {
        public PageCommit {
            if (runId == null || expectedRevision < 1 || objectsInspected < 0
                    || findings == null || findings.size() > 1000 || observedAt == null) {
                throw new IllegalArgumentException("Invalid reconciliation page commit");
            }
            findings = ListCopy.copy(findings);
            if (continuationCursor != null && continuationCursor.length() > 8192) {
                throw new IllegalArgumentException("Continuation cursor exceeds maximum length");
            }
        }
    }

    Uni<Void> start(TenantId tenant, RunStart run);
    /** Atomically advances run progress and appends every finding observation for this page. */
    Uni<Long> commitPage(TenantId tenant, PageCommit page);
    Uni<Void> finish(TenantId tenant, UUID runId, long expectedRevision, RunState terminalState,
                     String failureCode, Instant completedAt);

    /** Defensive copy helper kept private to this application contract. */
    final class ListCopy {
        private ListCopy() {}
        static <T> Collection<T> copy(Collection<T> values) {
            return java.util.List.copyOf(values);
        }
    }
}
