package tech.kayys.numou.developer.apicatalog.application.port;

import io.smallrye.mutiny.Uni;
import tech.kayys.numou.foundation.domain.tenant.TenantId;

import java.util.Optional;
import java.util.UUID;

/**
 * Durable write-ahead storage for immutable prepared reconciliation pages.
 * A prepared page is retained until its matching ledger receipt exists.
 */
public interface PreparedReconciliationPageStore {
    /** Idempotently stores a page; reusing its source/key with different evidence is rejected. */
    Uni<Void> save(TenantId tenant, UUID fencingToken, ArtifactReconciliationLedger.PageCommit page);

    /** Returns the oldest prepared page without a matching committed ledger receipt. */
    Uni<Optional<ArtifactReconciliationLedger.PageCommit>> findPending(TenantId tenant, UUID runId);
}
