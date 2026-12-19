package tech.kayys.numou.developer.apicatalog.postgres;

import io.smallrye.mutiny.Uni;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import tech.kayys.numou.developer.apicatalog.application.port.ReconciliationOperationalSnapshot;
import tech.kayys.numou.foundation.domain.tenant.TenantId;

import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.Objects;

/** Tenant-RLS-scoped operational read model for reconciliation health. */
@ApplicationScoped
public final class PostgresReconciliationOperationalSnapshot implements ReconciliationOperationalSnapshot {
    private final ApiCatalogJdbcTransactionManager transactions;

    @Inject
    public PostgresReconciliationOperationalSnapshot(ApiCatalogJdbcTransactionManager transactions) {
        this.transactions = Objects.requireNonNull(transactions);
    }

    @Override
    public Uni<Snapshot> capture(TenantId tenant, Instant capturedAt) {
        Objects.requireNonNull(tenant, "tenant");
        Objects.requireNonNull(capturedAt, "capturedAt");
        return transactions.withTenant(tenant, connection -> {
            try (PreparedStatement query = connection.prepareStatement("""
                    SELECT
                      count(*) FILTER (WHERE state='RUNNING' AND next_attempt_at <= ?) AS due_runs,
                      min(next_attempt_at) FILTER (WHERE state='RUNNING' AND next_attempt_at <= ?) AS oldest_due_at,
                      count(*) FILTER (WHERE state='RUNNING' AND consecutive_failures > 0) AS retrying_runs,
                      min(last_failure_at) FILTER (WHERE state='RUNNING' AND consecutive_failures > 0) AS oldest_retry_failure_at,
                      count(*) FILTER (WHERE state='RUNNING' AND lease_token IS NOT NULL AND lease_expires_at > ?) AS active_leases,
                      count(*) FILTER (WHERE state='RUNNING' AND lease_token IS NOT NULL AND lease_expires_at <= ?) AS expired_leases,
                      count(*) FILTER (WHERE state='PARTIAL') AS partial_runs,
                      count(*) FILTER (WHERE state='FAILED') AS failed_runs,
                      (SELECT count(*)
                         FROM developer_api_artifact_reconciliation_prepared_pages p
                        WHERE p.provider_tenant_id=?
                          AND NOT EXISTS (
                            SELECT 1 FROM developer_api_artifact_reconciliation_page_receipts r
                             WHERE r.provider_tenant_id=p.provider_tenant_id
                               AND r.run_id=p.run_id AND r.source=p.source
                               AND r.idempotency_key=p.idempotency_key
                          )) AS pending_prepared_pages
                    FROM developer_api_artifact_reconciliation_runs
                    WHERE provider_tenant_id=?
                    """)) {
                Timestamp at = Timestamp.from(capturedAt);
                query.setTimestamp(1, at);
                query.setTimestamp(2, at);
                query.setTimestamp(3, at);
                query.setTimestamp(4, at);
                query.setObject(5, tenant.value());
                query.setObject(6, tenant.value());
                try (ResultSet rows = query.executeQuery()) {
                    if (!rows.next()) throw new IllegalStateException("Operational snapshot query returned no row");
                    return new Snapshot(capturedAt, rows.getLong("due_runs"), instant(rows, "oldest_due_at"),
                            rows.getLong("retrying_runs"), instant(rows, "oldest_retry_failure_at"),
                            rows.getLong("active_leases"), rows.getLong("expired_leases"),
                            rows.getLong("pending_prepared_pages"), rows.getLong("partial_runs"),
                            rows.getLong("failed_runs"));
                }
            }
        });
    }

    private static Instant instant(ResultSet rows, String column) throws java.sql.SQLException {
        Timestamp value = rows.getTimestamp(column);
        return value == null ? null : value.toInstant();
    }
}
