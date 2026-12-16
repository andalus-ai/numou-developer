package tech.kayys.numou.developer.apicatalog.postgres;

import io.smallrye.mutiny.Uni;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import tech.kayys.numou.developer.apicatalog.application.port.ArtifactReconciliationLedger;
import tech.kayys.numou.developer.apicatalog.application.reconciliation.ArtifactReconciliationFinding;
import tech.kayys.numou.foundation.domain.tenant.TenantId;

import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

/** Tenant-scoped PostgreSQL ledger; page evidence and cursor advancement share one transaction. */
@ApplicationScoped
public final class PostgresArtifactReconciliationLedger implements ArtifactReconciliationLedger {
    private final ApiCatalogJdbcTransactionManager transactions;

    @Inject
    public PostgresArtifactReconciliationLedger(ApiCatalogJdbcTransactionManager transactions) {
        this.transactions = Objects.requireNonNull(transactions);
    }

    @Override
    public Uni<Void> start(TenantId tenant, RunStart run) {
        Objects.requireNonNull(tenant, "tenant");
        Objects.requireNonNull(run, "run");
        return transactions.withTenant(tenant, connection -> {
            try (PreparedStatement statement = connection.prepareStatement("""
                    INSERT INTO developer_api_artifact_reconciliation_runs
                        (run_id, provider_tenant_id, scan_mode, state, actor_reference,
                         correlation_id, started_at, updated_at)
                    VALUES (?, ?, ?, 'RUNNING', ?, ?, ?, ?)
                    """)) {
                statement.setObject(1, run.runId());
                statement.setObject(2, tenant.value());
                statement.setString(3, run.scanMode().name());
                statement.setString(4, run.actorReference());
                statement.setString(5, run.correlationId());
                statement.setTimestamp(6, Timestamp.from(run.startedAt()));
                statement.setTimestamp(7, Timestamp.from(run.startedAt()));
                statement.executeUpdate();
                return null;
            }
        });
    }

    @Override
    public Uni<Long> commitPage(TenantId tenant, PageCommit page) {
        Objects.requireNonNull(tenant, "tenant");
        Objects.requireNonNull(page, "page");
        for (ArtifactReconciliationFinding finding : page.findings()) {
            Objects.requireNonNull(finding, "finding");
            if (finding.findingKey() == null || !finding.findingKey().matches("[a-f0-9]{64}")
                    || finding.findingType() == null || finding.artifactReference() == null
                    || finding.artifactReference().isBlank() || finding.artifactReference().length() > 1024
                    || (finding.apiVersion() != null && finding.apiVersion().length() > 80)
                    || (finding.observedContentType() != null && finding.observedContentType().length() > 160)) {
                return Uni.createFrom().failure(new IllegalArgumentException("Invalid reconciliation finding"));
            }
        }

        return transactions.execute(() -> transactions.withTenant(tenant, connection -> {
            long nextRevision = advanceRun(connection, tenant, page);
            for (ArtifactReconciliationFinding finding : page.findings()) {
                UUID findingId = upsertFinding(connection, tenant, finding, page.observedAt());
                appendObservation(connection, tenant, page.runId(), findingId, finding, page.observedAt());
            }
            return nextRevision;
        }));
    }

    private static long advanceRun(java.sql.Connection connection, TenantId tenant, PageCommit page)
            throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement("""
                UPDATE developer_api_artifact_reconciliation_runs
                   SET continuation_cursor=?, pages_inspected=pages_inspected+1,
                       objects_inspected=objects_inspected+?, revision=revision+1
                 WHERE provider_tenant_id=? AND run_id=? AND state='RUNNING' AND revision=?
                 RETURNING revision
                """)) {
            statement.setString(1, page.continuationCursor());
            statement.setLong(2, page.objectsInspected());
            statement.setObject(3, tenant.value());
            statement.setObject(4, page.runId());
            statement.setLong(5, page.expectedRevision());
            try (ResultSet rows = statement.executeQuery()) {
                if (!rows.next()) {
                    throw new PostgresApiProductRepository.OptimisticLockException(
                            "Reconciliation run is missing, terminal, or has advanced; reload before retrying");
                }
                return rows.getLong(1);
            }
        }
    }

    private static UUID upsertFinding(java.sql.Connection connection, TenantId tenant,
            ArtifactReconciliationFinding finding, Instant observedAt) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement("""
                INSERT INTO developer_api_artifact_reconciliation_findings
                    (provider_tenant_id, finding_key, finding_type, product_id, api_version,
                     artifact_reference, expected_sha256, observed_sha256,
                     expected_content_length, observed_content_length, observed_content_type,
                     observed_last_modified, first_seen_at, last_seen_at, observation_count)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1)
                ON CONFLICT (provider_tenant_id, finding_key) DO UPDATE
                   SET finding_type=EXCLUDED.finding_type,
                       product_id=EXCLUDED.product_id,
                       api_version=EXCLUDED.api_version,
                       artifact_reference=EXCLUDED.artifact_reference,
                       expected_sha256=EXCLUDED.expected_sha256,
                       observed_sha256=EXCLUDED.observed_sha256,
                       expected_content_length=EXCLUDED.expected_content_length,
                       observed_content_length=EXCLUDED.observed_content_length,
                       observed_content_type=EXCLUDED.observed_content_type,
                       observed_last_modified=EXCLUDED.observed_last_modified,
                       last_seen_at=EXCLUDED.last_seen_at,
                       observation_count=developer_api_artifact_reconciliation_findings.observation_count+1
                RETURNING finding_id
                """)) {
            statement.setObject(1, tenant.value());
            statement.setString(2, finding.findingKey());
            statement.setString(3, finding.findingType().name());
            statement.setObject(4, finding.productId());
            statement.setString(5, finding.apiVersion());
            statement.setString(6, finding.artifactReference());
            statement.setString(7, finding.expectedSha256());
            statement.setString(8, finding.observedSha256());
            nullableLong(statement, 9, finding.expectedContentLength());
            nullableLong(statement, 10, finding.observedContentLength());
            statement.setString(11, finding.observedContentType());
            if (finding.observedLastModified() == null) statement.setTimestamp(12, null);
            else statement.setTimestamp(12, Timestamp.from(finding.observedLastModified()));
            statement.setTimestamp(13, Timestamp.from(observedAt));
            statement.setTimestamp(14, Timestamp.from(observedAt));
            try (ResultSet rows = statement.executeQuery()) {
                if (!rows.next()) throw new SQLException("Finding upsert returned no identity");
                return rows.getObject(1, UUID.class);
            }
        }
    }

    private static void appendObservation(java.sql.Connection connection, TenantId tenant, UUID runId,
            UUID findingId, ArtifactReconciliationFinding finding, Instant observedAt) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement("""
                INSERT INTO developer_api_artifact_reconciliation_observations
                    (provider_tenant_id, finding_id, run_id, observed_sha256,
                     observed_content_length, observed_content_type, observed_last_modified, observed_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """)) {
            statement.setObject(1, tenant.value());
            statement.setObject(2, findingId);
            statement.setObject(3, runId);
            statement.setString(4, finding.observedSha256());
            nullableLong(statement, 5, finding.observedContentLength());
            statement.setString(6, finding.observedContentType());
            if (finding.observedLastModified() == null) statement.setTimestamp(7, null);
            else statement.setTimestamp(7, Timestamp.from(finding.observedLastModified()));
            statement.setTimestamp(8, Timestamp.from(observedAt));
            statement.executeUpdate();
        }
    }

    @Override
    public Uni<Void> finish(TenantId tenant, UUID runId, long expectedRevision, RunState terminalState,
                            String failureCode, Instant completedAt) {
        Objects.requireNonNull(tenant, "tenant");
        Objects.requireNonNull(runId, "runId");
        Objects.requireNonNull(terminalState, "terminalState");
        Objects.requireNonNull(completedAt, "completedAt");
        if (terminalState == RunState.RUNNING || expectedRevision < 1
                || (failureCode != null && (failureCode.isBlank() || failureCode.length() > 120))) {
            return Uni.createFrom().failure(new IllegalArgumentException("Invalid terminal reconciliation state"));
        }
        return transactions.withTenant(tenant, connection -> {
            try (PreparedStatement statement = connection.prepareStatement("""
                    UPDATE developer_api_artifact_reconciliation_runs
                       SET state=?, failure_code=?, completed_at=?, revision=revision+1
                     WHERE provider_tenant_id=? AND run_id=? AND state='RUNNING' AND revision=?
                    """)) {
                statement.setString(1, terminalState.name());
                statement.setString(2, failureCode);
                statement.setTimestamp(3, Timestamp.from(completedAt));
                statement.setObject(4, tenant.value());
                statement.setObject(5, runId);
                statement.setLong(6, expectedRevision);
                if (statement.executeUpdate() != 1) {
                    throw new PostgresApiProductRepository.OptimisticLockException(
                            "Reconciliation run is missing, terminal, or has advanced; reload before finishing");
                }
                return null;
            }
        });
    }

    private static void nullableLong(PreparedStatement statement, int index, Long value) throws SQLException {
        if (value == null) statement.setNull(index, java.sql.Types.BIGINT);
        else statement.setLong(index, value);
    }
}
