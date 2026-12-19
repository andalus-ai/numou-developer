package tech.kayys.numou.developer.apicatalog.application.port;

import io.smallrye.mutiny.Uni;
import tech.kayys.numou.developer.apicatalog.application.reconciliation.ArtifactReconciliationFinding;
import tech.kayys.numou.foundation.domain.tenant.TenantId;

import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.UUID;

/** Persistence boundary for durable, read-only API artifact reconciliation. */
public interface ArtifactReconciliationLedger {
    enum ScanMode { REGISTRY_TO_STORAGE, STORAGE_TO_REGISTRY, FULL }
    enum RunState { RUNNING, COMPLETED, PARTIAL, FAILED, CANCELLED }
    enum PageSource { REGISTRY, STORAGE }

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

    record RunSnapshot(UUID runId, ScanMode scanMode, RunState state, long revision,
                        String registryCursor, String storageCursor,
                        boolean registryComplete, boolean storageComplete,
                        PageSource lastPageSource, long pagesInspected, long objectsInspected) {
        public RunSnapshot {
            if (runId == null || scanMode == null || state == null || revision < 1
                    || pagesInspected < 0 || objectsInspected < 0) {
                throw new IllegalArgumentException("Invalid reconciliation run snapshot");
            }
        }
        public boolean completeForMode() {
            return switch (scanMode) {
                case REGISTRY_TO_STORAGE -> registryComplete;
                case STORAGE_TO_REGISTRY -> storageComplete;
                case FULL -> registryComplete && storageComplete;
            };
        }
    }

    /**
     * A page is identified by a caller-generated stable key scoped to one run and source.
     * Replaying the same key and payload returns the original committed revision without
     * appending duplicate observations; reusing the key for different evidence is rejected.
     */
    record PageCommit(UUID runId, long expectedRevision, PageSource source, String idempotencyKey,
                      String sourceCursor, String continuationCursor, boolean sourceComplete, long objectsInspected,
                      Collection<ArtifactReconciliationFinding> findings, Instant observedAt) {
        public PageCommit {
            if (runId == null || expectedRevision < 1 || source == null
                    || idempotencyKey == null || idempotencyKey.isBlank() || idempotencyKey.length() > 160
                    || objectsInspected < 0 || findings == null || findings.size() > 1000 || observedAt == null) {
                throw new IllegalArgumentException("Invalid reconciliation page commit");
            }
            findings = List.copyOf(findings);
            if ((sourceCursor != null && sourceCursor.length() > 8192)
                    || (continuationCursor != null && continuationCursor.length() > 8192)) {
                throw new IllegalArgumentException("Reconciliation cursor exceeds maximum length");
            }
            if (sourceComplete && continuationCursor != null) {
                throw new IllegalArgumentException("A completed source page cannot retain a continuation cursor");
            }
            if (!sourceComplete && continuationCursor == null) {
                throw new IllegalArgumentException("A non-terminal source page must provide a continuation cursor");
            }
            if (!sourceComplete && sourceCursor != null && sourceCursor.equals(continuationCursor)) {
                throw new IllegalArgumentException("A non-terminal source page must advance its continuation cursor");
            }
        }
    }

    record ScheduledRun(UUID runId, Instant nextAttemptAt, int consecutiveFailures) {
        public ScheduledRun {
            if (runId == null || nextAttemptAt == null || consecutiveFailures < 0) {
                throw new IllegalArgumentException("Invalid scheduled reconciliation run");
            }
        }
    }

    record RetryState(int consecutiveFailures, Instant nextAttemptAt, String lastFailureCode) {
        public RetryState {
            if (consecutiveFailures < 0 || nextAttemptAt == null
                    || (lastFailureCode != null && lastFailureCode.length() > 120)) {
                throw new IllegalArgumentException("Invalid reconciliation retry state");
            }
        }
    }

    Uni<Void> start(TenantId tenant, RunStart run);
    Uni<RunSnapshot> find(TenantId tenant, UUID runId);
    /** Returns only due RUNNING runs inside the supplied tenant and within a strict batch bound. */
    default Uni<List<ScheduledRun>> findDueRuns(TenantId tenant, Instant now, int limit) {
        return Uni.createFrom().failure(new UnsupportedOperationException("Due-run scheduling is not supported"));
    }
    default Uni<RetryState> findRetryState(TenantId tenant, UUID runId) {
        return Uni.createFrom().item(new RetryState(0, Instant.EPOCH, null));
    }
    /** Records a fenced failure and expires this worker's lease; terminal failures become PARTIAL. */
    default Uni<Void> recordFailure(TenantId tenant, UUID runId, UUID fencingToken, String failureCode,
                                    Instant retryAt, boolean terminal, Instant failedAt) {
        return Uni.createFrom().failure(new UnsupportedOperationException("Durable retry state is not supported"));
    }
    /** Clears consecutive failure state after a successfully committed page. */
    default Uni<Void> recordSuccess(TenantId tenant, UUID runId, UUID fencingToken, Instant succeededAt) {
        return Uni.createFrom().voidItem();
    }
    /** Atomically advances only the selected source cursor and appends page evidence plus its receipt. */

    record WorkerLease(UUID runId, String owner, UUID fencingToken, Instant expiresAt, long revision) {
        public WorkerLease {
            if (runId == null || owner == null || owner.isBlank() || owner.length() > 160
                    || fencingToken == null || expiresAt == null || revision < 1) {
                throw new IllegalArgumentException("Invalid reconciliation worker lease");
            }
        }
    }

    /** Claims an unleased or expired RUNNING run with a caller-generated fencing token. */
    default Uni<WorkerLease> claimLease(TenantId tenant, UUID runId, String owner, UUID fencingToken,
                                        Instant now, Instant expiresAt) {
        return Uni.createFrom().failure(new UnsupportedOperationException("Worker leases are not supported by this ledger"));
    }
    /** Renews only the currently active lease identified by its fencing token. */
    default Uni<WorkerLease> renewLease(TenantId tenant, UUID runId, UUID fencingToken,
                                        Instant now, Instant expiresAt) {
        return Uni.createFrom().failure(new UnsupportedOperationException("Worker leases are not supported by this ledger"));
    }
    /** Expires the matching lease without clearing its fencing token. */
    default Uni<Void> releaseLease(TenantId tenant, UUID runId, UUID fencingToken, Instant now) {
        return Uni.createFrom().failure(new UnsupportedOperationException("Worker leases are not supported by this ledger"));
    }
    Uni<Long> commitPage(TenantId tenant, PageCommit page);
    default Uni<Long> commitPage(TenantId tenant, UUID fencingToken, PageCommit page) {
        return Uni.createFrom().failure(new UnsupportedOperationException("Fenced page commits are not supported by this ledger"));
    }
    Uni<Void> finish(TenantId tenant, UUID runId, long expectedRevision, RunState terminalState,
                     String failureCode, Instant completedAt);
    default Uni<Void> finish(TenantId tenant, UUID runId, long expectedRevision, RunState terminalState,
                             String failureCode, Instant completedAt, UUID fencingToken) {
        return Uni.createFrom().failure(new UnsupportedOperationException("Fenced terminal transitions are not supported by this ledger"));
    }
}
