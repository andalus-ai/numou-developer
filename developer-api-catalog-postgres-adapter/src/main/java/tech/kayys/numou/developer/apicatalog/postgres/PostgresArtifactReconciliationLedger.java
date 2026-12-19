package tech.kayys.numou.developer.apicatalog.postgres;

import io.smallrye.mutiny.Uni;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import tech.kayys.numou.developer.apicatalog.application.port.ArtifactReconciliationLedger;
import tech.kayys.numou.developer.apicatalog.application.reconciliation.ArtifactReconciliationFinding;
import tech.kayys.numou.foundation.domain.tenant.TenantId;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.Objects;
import java.util.UUID;

/** Tenant-scoped PostgreSQL ledger; source progress, evidence and idempotency receipt commit atomically. */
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
    public Uni<RunSnapshot> find(TenantId tenant, UUID runId) {
        Objects.requireNonNull(tenant, "tenant");
        Objects.requireNonNull(runId, "runId");
        return transactions.withTenant(tenant, connection -> {
            try (PreparedStatement statement = connection.prepareStatement("""
                    SELECT run_id, scan_mode, state, revision, registry_cursor, storage_cursor,
                           registry_complete, storage_complete, last_page_source,
                           pages_inspected, objects_inspected
                      FROM developer_api_artifact_reconciliation_runs
                     WHERE provider_tenant_id=? AND run_id=?
                    """)) {
                statement.setObject(1, tenant.value());
                statement.setObject(2, runId);
                try (ResultSet rows = statement.executeQuery()) {
                    if (!rows.next()) return null;
                    String lastSource = rows.getString("last_page_source");
                    return new RunSnapshot(rows.getObject("run_id", UUID.class),
                            ScanMode.valueOf(rows.getString("scan_mode")),
                            RunState.valueOf(rows.getString("state")), rows.getLong("revision"),
                            rows.getString("registry_cursor"), rows.getString("storage_cursor"),
                            rows.getBoolean("registry_complete"), rows.getBoolean("storage_complete"),
                            lastSource == null ? null : PageSource.valueOf(lastSource),
                            rows.getLong("pages_inspected"), rows.getLong("objects_inspected"));
                }
            }
        }).onItem().ifNull().failWith(() -> new IllegalArgumentException("Reconciliation run was not found"));
    }


    @Override
    public Uni<RunPage> listRuns(TenantId tenant, int page, int size) {
        validatePage(page, size);
        return transactions.withTenant(tenant, connection -> {
            long total;
            try (PreparedStatement count = connection.prepareStatement(
                    "SELECT count(*) FROM developer_api_artifact_reconciliation_runs WHERE provider_tenant_id=?")) {
                count.setObject(1, tenant.value());
                try (ResultSet rows = count.executeQuery()) { rows.next(); total = rows.getLong(1); }
            }
            var items = new java.util.ArrayList<RunSnapshot>();
            try (PreparedStatement query = connection.prepareStatement("""
                    SELECT run_id, scan_mode, state, revision, registry_cursor, storage_cursor,
                           registry_complete, storage_complete, last_page_source,
                           pages_inspected, objects_inspected
                      FROM developer_api_artifact_reconciliation_runs
                     WHERE provider_tenant_id=?
                     ORDER BY started_at DESC, run_id DESC
                     LIMIT ? OFFSET ?
                    """)) {
                query.setObject(1, tenant.value()); query.setInt(2, size);
                query.setLong(3, (long) page * size);
                try (ResultSet rows = query.executeQuery()) {
                    while (rows.next()) {
                        String last = rows.getString("last_page_source");
                        items.add(new RunSnapshot(rows.getObject("run_id", UUID.class),
                                ScanMode.valueOf(rows.getString("scan_mode")), RunState.valueOf(rows.getString("state")),
                                rows.getLong("revision"), rows.getString("registry_cursor"), rows.getString("storage_cursor"),
                                rows.getBoolean("registry_complete"), rows.getBoolean("storage_complete"),
                                last == null ? null : PageSource.valueOf(last), rows.getLong("pages_inspected"),
                                rows.getLong("objects_inspected")));
                    }
                }
            }
            return new RunPage(items, total, page, size);
        });
    }

    @Override
    public Uni<FindingPage> listFindings(TenantId tenant, UUID runId, String resolutionState, int page, int size) {
        validatePage(page, size);
        if (resolutionState != null && !java.util.Set.of("OPEN", "ACKNOWLEDGED", "RESOLVED", "FALSE_POSITIVE").contains(resolutionState))
            return Uni.createFrom().failure(new IllegalArgumentException("Invalid finding resolution state"));
        return transactions.withTenant(tenant, connection -> {
            String filter = resolutionState == null ? "" : " AND f.resolution_state=?";
            String base = """
                    FROM developer_api_artifact_reconciliation_findings f
                    WHERE f.provider_tenant_id=?
                      AND EXISTS (SELECT 1 FROM developer_api_artifact_reconciliation_observations o
                                   WHERE o.provider_tenant_id=f.provider_tenant_id
                                     AND o.finding_id=f.finding_id AND o.run_id=?)
                    """ + filter;
            long total;
            try (PreparedStatement count = connection.prepareStatement("SELECT count(*) " + base)) {
                count.setObject(1, tenant.value()); count.setObject(2, runId);
                if (resolutionState != null) count.setString(3, resolutionState);
                try (ResultSet rows = count.executeQuery()) { rows.next(); total = rows.getLong(1); }
            }
            var items = new java.util.ArrayList<FindingView>();
            try (PreparedStatement query = connection.prepareStatement("""
                    SELECT f.finding_id, f.finding_key, f.finding_type, f.product_id, f.api_version,
                           f.artifact_reference, f.expected_sha256, f.observed_sha256,
                           f.expected_content_length, f.observed_content_length, f.observed_content_type,
                           f.observed_last_modified, f.resolution_state, f.acknowledged_actor,
                           f.acknowledgement_reason, f.acknowledged_at, f.resolution_actor,
                           f.resolution_reason, f.resolved_at, f.first_seen_at, f.last_seen_at,
                           f.observation_count
                    """ + base + " ORDER BY f.last_seen_at DESC, f.finding_id LIMIT ? OFFSET ?")) {
                query.setObject(1, tenant.value()); query.setObject(2, runId);
                int index = 3;
                if (resolutionState != null) query.setString(index++, resolutionState);
                query.setInt(index++, size); query.setLong(index, (long) page * size);
                try (ResultSet rows = query.executeQuery()) {
                    while (rows.next()) items.add(new FindingView(rows.getObject("finding_id", UUID.class),
                            rows.getString("finding_key"), rows.getString("finding_type"),
                            rows.getObject("product_id", UUID.class), rows.getString("api_version"),
                            rows.getString("artifact_reference"), rows.getString("expected_sha256"),
                            rows.getString("observed_sha256"), nullableLong(rows, "expected_content_length"),
                            nullableLong(rows, "observed_content_length"), rows.getString("observed_content_type"),
                            instant(rows, "observed_last_modified"), rows.getString("resolution_state"),
                            rows.getString("acknowledged_actor"), rows.getString("acknowledgement_reason"),
                            instant(rows, "acknowledged_at"), rows.getString("resolution_actor"),
                            rows.getString("resolution_reason"), instant(rows, "resolved_at"),
                            instant(rows, "first_seen_at"), instant(rows, "last_seen_at"),
                            rows.getLong("observation_count")));
                }
            }
            return new FindingPage(items, total, page, size);
        });
    }

    @Override
    public Uni<Void> updateFindingDisposition(TenantId tenant, UUID findingId, FindingDisposition disposition,
            String actorReference, String reason, Instant occurredAt) {
        Objects.requireNonNull(tenant); Objects.requireNonNull(findingId); Objects.requireNonNull(disposition);
        if (actorReference == null || actorReference.isBlank() || actorReference.length() > 160
                || reason == null || reason.isBlank() || reason.trim().length() > 500 || occurredAt == null)
            return Uni.createFrom().failure(new IllegalArgumentException("Verified actor and a reason of 1..500 characters are required"));
        String sql = disposition == FindingDisposition.ACKNOWLEDGED
                ? """
                  UPDATE developer_api_artifact_reconciliation_findings
                     SET resolution_state='ACKNOWLEDGED', acknowledged_actor=?, acknowledgement_reason=?, acknowledged_at=?
                   WHERE provider_tenant_id=? AND finding_id=? AND resolution_state='OPEN'
                  """
                : """
                  UPDATE developer_api_artifact_reconciliation_findings
                     SET resolution_state=?, resolution_actor=?, resolution_reason=?, resolved_at=?
                   WHERE provider_tenant_id=? AND finding_id=? AND resolution_state IN ('OPEN','ACKNOWLEDGED')
                  """;
        return transactions.withTenant(tenant, connection -> {
            try (PreparedStatement statement = connection.prepareStatement(sql)) {
                int i = 1;
                if (disposition == FindingDisposition.ACKNOWLEDGED) {
                    statement.setString(i++, actorReference); statement.setString(i++, reason.trim());
                    statement.setTimestamp(i++, Timestamp.from(occurredAt));
                } else {
                    statement.setString(i++, disposition.name()); statement.setString(i++, actorReference);
                    statement.setString(i++, reason.trim()); statement.setTimestamp(i++, Timestamp.from(occurredAt));
                }
                statement.setObject(i++, tenant.value()); statement.setObject(i, findingId);
                if (statement.executeUpdate() != 1)
                    throw new PostgresApiProductRepository.OptimisticLockException(
                            "Finding is missing, already terminal, or its disposition has changed");
                return null;
            }
        });
    }

    private static void validatePage(int page, int size) {
        if (page < 0 || size < 1 || size > 100)
            throw new IllegalArgumentException("page must be non-negative and size must be between 1 and 100");
    }
    private static Long nullableLong(ResultSet rows, String column) throws SQLException {
        long value = rows.getLong(column); return rows.wasNull() ? null : value;
    }
    private static Instant instant(ResultSet rows, String column) throws SQLException {
        Timestamp value = rows.getTimestamp(column); return value == null ? null : value.toInstant();
    }

    @Override
    public Uni<java.util.List<ScheduledRun>> findDueRuns(TenantId tenant, Instant now, int limit) {
        if (tenant == null || now == null || limit < 1 || limit > 50) {
            return Uni.createFrom().failure(new IllegalArgumentException("Invalid due-run query"));
        }
        return transactions.withTenant(tenant, connection -> {
            try (PreparedStatement statement = connection.prepareStatement("""
                    SELECT run_id, next_attempt_at, consecutive_failures
                      FROM developer_api_artifact_reconciliation_runs
                     WHERE provider_tenant_id=? AND state='RUNNING'
                       AND next_attempt_at <= ?
                       AND (lease_token IS NULL OR lease_expires_at <= clock_timestamp())
                     ORDER BY next_attempt_at, started_at, run_id
                     LIMIT ?
                    """)) {
                statement.setObject(1, tenant.value());
                statement.setTimestamp(2, Timestamp.from(now));
                statement.setInt(3, limit);
                java.util.List<ScheduledRun> due = new java.util.ArrayList<>();
                try (ResultSet rows = statement.executeQuery()) {
                    while (rows.next()) due.add(new ScheduledRun(rows.getObject(1, UUID.class),
                            rows.getTimestamp(2).toInstant(), rows.getInt(3)));
                }
                return java.util.List.copyOf(due);
            }
        });
    }

    @Override
    public Uni<RetryState> findRetryState(TenantId tenant, UUID runId) {
        if (tenant == null || runId == null) {
            return Uni.createFrom().failure(new IllegalArgumentException("Tenant and run are required"));
        }
        return transactions.withTenant(tenant, connection -> {
            try (PreparedStatement statement = connection.prepareStatement("""
                    SELECT consecutive_failures, next_attempt_at, last_failure_code
                      FROM developer_api_artifact_reconciliation_runs
                     WHERE provider_tenant_id=? AND run_id=?
                    """)) {
                statement.setObject(1, tenant.value());
                statement.setObject(2, runId);
                try (ResultSet rows = statement.executeQuery()) {
                    if (!rows.next()) throw new IllegalArgumentException("Reconciliation run was not found");
                    return new RetryState(rows.getInt(1), rows.getTimestamp(2).toInstant(), rows.getString(3));
                }
            }
        });
    }

    @Override
    public Uni<Void> recordFailure(TenantId tenant, UUID runId, UUID fencingToken, String failureCode,
                                   Instant retryAt, boolean terminal, Instant failedAt) {
        if (tenant == null || runId == null || fencingToken == null || failureCode == null
                || failureCode.isBlank() || failureCode.length() > 120 || retryAt == null || failedAt == null) {
            return Uni.createFrom().failure(new IllegalArgumentException("Invalid reconciliation retry failure"));
        }
        return transactions.withTenant(tenant, connection -> {
            try (PreparedStatement statement = connection.prepareStatement("""
                    UPDATE developer_api_artifact_reconciliation_runs
                       SET consecutive_failures=consecutive_failures+1,
                           last_failure_code=?, last_failure_at=?, next_attempt_at=?,
                           state=CASE WHEN ? THEN
                               CASE WHEN pages_inspected > 0 THEN 'PARTIAL' ELSE 'FAILED' END
                               ELSE state END,
                           failure_code=CASE WHEN ? THEN ? ELSE failure_code END,
                           completed_at=CASE WHEN ? THEN ? ELSE completed_at END,
                           lease_owner=CASE WHEN ? THEN NULL ELSE lease_owner END,
                           lease_token=CASE WHEN ? THEN NULL ELSE lease_token END,
                           lease_expires_at=CASE WHEN ? THEN NULL ELSE clock_timestamp() END,
                           revision=revision+1
                     WHERE provider_tenant_id=? AND run_id=? AND state='RUNNING'
                       AND lease_token=? AND lease_expires_at > clock_timestamp()
                    """)) {
                statement.setString(1, failureCode);
                statement.setTimestamp(2, Timestamp.from(failedAt));
                statement.setTimestamp(3, Timestamp.from(retryAt));
                statement.setBoolean(4, terminal);
                statement.setBoolean(5, terminal);
                statement.setString(6, failureCode);
                statement.setBoolean(7, terminal);
                statement.setTimestamp(8, Timestamp.from(failedAt));
                statement.setBoolean(9, terminal);
                statement.setBoolean(10, terminal);
                statement.setBoolean(11, terminal);
                statement.setObject(12, tenant.value());
                statement.setObject(13, runId);
                statement.setObject(14, fencingToken);
                if (statement.executeUpdate() != 1) {
                    throw new PostgresApiProductRepository.OptimisticLockException(
                            "Cannot record failure after lease expiry, replacement, or run termination");
                }
                return null;
            }
        });
    }

    @Override
    public Uni<Void> recordSuccess(TenantId tenant, UUID runId, UUID fencingToken, Instant succeededAt) {
        if (tenant == null || runId == null || fencingToken == null || succeededAt == null) {
            return Uni.createFrom().failure(new IllegalArgumentException("Invalid reconciliation success"));
        }
        return transactions.withTenant(tenant, connection -> {
            try (PreparedStatement statement = connection.prepareStatement("""
                    UPDATE developer_api_artifact_reconciliation_runs
                       SET consecutive_failures=0, next_attempt_at=?, last_failure_code=NULL,
                           last_failure_at=NULL, revision=revision+1
                     WHERE provider_tenant_id=? AND run_id=? AND state='RUNNING'
                       AND lease_token=? AND lease_expires_at > clock_timestamp()
                    """)) {
                statement.setTimestamp(1, Timestamp.from(succeededAt));
                statement.setObject(2, tenant.value());
                statement.setObject(3, runId);
                statement.setObject(4, fencingToken);
                if (statement.executeUpdate() != 1) {
                    throw new PostgresApiProductRepository.OptimisticLockException(
                            "Cannot record success after lease expiry, replacement, or run termination");
                }
                return null;
            }
        });
    }

    @Override
    public Uni<WorkerLease> claimLease(TenantId tenant, UUID runId, String owner, UUID fencingToken,
                                       Instant now, Instant expiresAt) {
        if (tenant == null || runId == null || owner == null || owner.isBlank() || owner.length() > 160
                || fencingToken == null || now == null || expiresAt == null || !expiresAt.isAfter(now)) {
            return Uni.createFrom().failure(new IllegalArgumentException("Invalid lease claim"));
        }
        return transactions.withTenant(tenant, connection -> {
            try (PreparedStatement statement = connection.prepareStatement("""
                    UPDATE developer_api_artifact_reconciliation_runs
                       SET lease_owner=?, lease_token=?, lease_expires_at=?, revision=revision+1
                     WHERE provider_tenant_id=? AND run_id=? AND state='RUNNING'
                       AND (lease_token IS NULL OR (lease_expires_at <= ? AND lease_token <> ?))
                    RETURNING lease_owner, lease_token, lease_expires_at, revision
                    """)) {
                statement.setString(1, owner); statement.setObject(2, fencingToken);
                statement.setTimestamp(3, Timestamp.from(expiresAt)); statement.setObject(4, tenant.value());
                statement.setObject(5, runId); statement.setTimestamp(6, Timestamp.from(now));
                statement.setObject(7, fencingToken);
                try (ResultSet rows = statement.executeQuery()) {
                    if (!rows.next()) throw new PostgresApiProductRepository.OptimisticLockException(
                            "Run is not RUNNING or is held by another active worker");
                    return new WorkerLease(runId, rows.getString(1), rows.getObject(2, UUID.class),
                            rows.getTimestamp(3).toInstant(), rows.getLong(4));
                }
            }
        });
    }

    @Override
    public Uni<WorkerLease> renewLease(TenantId tenant, UUID runId, UUID fencingToken,
                                       Instant now, Instant expiresAt) {
        if (tenant == null || runId == null || fencingToken == null || now == null
                || expiresAt == null || !expiresAt.isAfter(now)) {
            return Uni.createFrom().failure(new IllegalArgumentException("Invalid lease renewal"));
        }
        return transactions.withTenant(tenant, connection -> {
            try (PreparedStatement statement = connection.prepareStatement("""
                    UPDATE developer_api_artifact_reconciliation_runs
                       SET lease_expires_at=?, revision=revision+1
                     WHERE provider_tenant_id=? AND run_id=? AND state='RUNNING'
                       AND lease_token=? AND lease_expires_at > ?
                    RETURNING lease_owner, lease_token, lease_expires_at, revision
                    """)) {
                statement.setTimestamp(1, Timestamp.from(expiresAt)); statement.setObject(2, tenant.value());
                statement.setObject(3, runId); statement.setObject(4, fencingToken);
                statement.setTimestamp(5, Timestamp.from(now));
                try (ResultSet rows = statement.executeQuery()) {
                    if (!rows.next()) throw new PostgresApiProductRepository.OptimisticLockException(
                            "Lease expired, was replaced, or run is terminal");
                    return new WorkerLease(runId, rows.getString(1), rows.getObject(2, UUID.class),
                            rows.getTimestamp(3).toInstant(), rows.getLong(4));
                }
            }
        });
    }

    @Override
    public Uni<Void> releaseLease(TenantId tenant, UUID runId, UUID fencingToken, Instant now) {
        if (tenant == null || runId == null || fencingToken == null || now == null)
            return Uni.createFrom().failure(new IllegalArgumentException("Invalid lease release"));
        return transactions.withTenant(tenant, connection -> {
            try (PreparedStatement statement = connection.prepareStatement("""
                    UPDATE developer_api_artifact_reconciliation_runs
                       SET lease_expires_at=?, revision=revision+1
                     WHERE provider_tenant_id=? AND run_id=? AND lease_token=? AND state='RUNNING'
                    """)) {
                statement.setTimestamp(1, Timestamp.from(now)); statement.setObject(2, tenant.value());
                statement.setObject(3, runId); statement.setObject(4, fencingToken);
                if (statement.executeUpdate() != 1) throw new PostgresApiProductRepository.OptimisticLockException(
                        "Lease is missing, replaced, or run is terminal");
                return null;
            }
        });
    }

    @Override
    public Uni<Long> commitPage(TenantId tenant, PageCommit page) {
        return commitPage(tenant, null, page);
    }

    @Override
    public Uni<Long> commitPage(TenantId tenant, UUID fencingToken, PageCommit page) {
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
        final String payloadDigest = payloadDigest(page);

        return transactions.execute(() -> transactions.withTenant(tenant, connection -> {
            Long replayedRevision = findReceipt(connection, tenant, page, payloadDigest);
            if (replayedRevision != null) return replayedRevision;

            long nextRevision = advanceRun(connection, tenant, page, fencingToken);
            for (ArtifactReconciliationFinding finding : page.findings()) {
                UUID findingId = upsertFinding(connection, tenant, finding, page.observedAt());
                appendObservation(connection, tenant, page.runId(), findingId, finding, page.observedAt());
            }
            insertReceipt(connection, tenant, page, payloadDigest, nextRevision);
            return nextRevision;
        }));
    }

    private static Long findReceipt(java.sql.Connection connection, TenantId tenant,
                                    PageCommit page, String payloadDigest) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement("""
                SELECT payload_sha256, committed_revision
                  FROM developer_api_artifact_reconciliation_page_receipts
                 WHERE provider_tenant_id=? AND run_id=? AND source=? AND idempotency_key=?
                """)) {
            statement.setObject(1, tenant.value());
            statement.setObject(2, page.runId());
            statement.setString(3, page.source().name());
            statement.setString(4, page.idempotencyKey());
            try (ResultSet rows = statement.executeQuery()) {
                if (!rows.next()) return null;
                if (!payloadDigest.equals(rows.getString("payload_sha256"))) {
                    throw new IllegalArgumentException("Idempotency key was already used for different page evidence");
                }
                return rows.getLong("committed_revision");
            }
        }
    }

    private static long advanceRun(java.sql.Connection connection, TenantId tenant, PageCommit page, UUID fencingToken)
            throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement("""
                UPDATE developer_api_artifact_reconciliation_runs
                   SET continuation_cursor=?,
                       registry_cursor=CASE WHEN ?='REGISTRY' THEN ? ELSE registry_cursor END,
                       storage_cursor=CASE WHEN ?='STORAGE' THEN ? ELSE storage_cursor END,
                       registry_complete=CASE WHEN ?='REGISTRY' THEN ? ELSE registry_complete END,
                       storage_complete=CASE WHEN ?='STORAGE' THEN ? ELSE storage_complete END,
                       last_page_source=?,
                       pages_inspected=pages_inspected+1,
                       objects_inspected=objects_inspected+?, revision=revision+1
                 WHERE provider_tenant_id=? AND run_id=? AND state='RUNNING' AND revision=?
                   AND ((lease_token IS NULL AND CAST(? AS UUID) IS NULL) OR (lease_token=? AND lease_expires_at > clock_timestamp()))
                 RETURNING revision
                """)) {
            statement.setString(1, page.continuationCursor());
            statement.setString(2, page.source().name());
            statement.setString(3, page.continuationCursor());
            statement.setString(4, page.source().name());
            statement.setString(5, page.continuationCursor());
            statement.setString(6, page.source().name());
            statement.setBoolean(7, page.sourceComplete());
            statement.setString(8, page.source().name());
            statement.setBoolean(9, page.sourceComplete());
            statement.setString(10, page.source().name());
            statement.setLong(11, page.objectsInspected());
            statement.setObject(12, tenant.value());
            statement.setObject(13, page.runId());
            statement.setLong(14, page.expectedRevision());
            statement.setObject(15, fencingToken); statement.setObject(16, fencingToken);
            try (ResultSet rows = statement.executeQuery()) {
                if (!rows.next()) {
                    throw new PostgresApiProductRepository.OptimisticLockException(
                            "Reconciliation run is missing, terminal, or has advanced; reload before retrying");
                }
                return rows.getLong(1);
            }
        }
    }

    private static void insertReceipt(java.sql.Connection connection, TenantId tenant, PageCommit page,
                                      String payloadDigest, long committedRevision) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement("""
                INSERT INTO developer_api_artifact_reconciliation_page_receipts
                    (provider_tenant_id, run_id, source, idempotency_key, payload_sha256,
                     committed_revision, objects_inspected, finding_count, committed_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """)) {
            statement.setObject(1, tenant.value());
            statement.setObject(2, page.runId());
            statement.setString(3, page.source().name());
            statement.setString(4, page.idempotencyKey());
            statement.setString(5, payloadDigest);
            statement.setLong(6, committedRevision);
            statement.setLong(7, page.objectsInspected());
            statement.setInt(8, page.findings().size());
            statement.setTimestamp(9, Timestamp.from(page.observedAt()));
            statement.executeUpdate();
        }
    }

    private static String payloadDigest(PageCommit page) {
        StringBuilder canonical = new StringBuilder();
        appendCanonical(canonical, page.runId());
        appendCanonical(canonical, page.source());
        appendCanonical(canonical, page.sourceCursor());
        appendCanonical(canonical, page.continuationCursor());
        appendCanonical(canonical, page.sourceComplete());
        appendCanonical(canonical, page.objectsInspected());
        appendCanonical(canonical, page.observedAt());
        appendCanonical(canonical, page.findings().size());
        page.findings().stream().sorted(Comparator.comparing(ArtifactReconciliationFinding::findingKey))
                .forEach(f -> {
                    appendCanonical(canonical, f.findingKey());
                    appendCanonical(canonical, f.findingType());
                    appendCanonical(canonical, f.productId());
                    appendCanonical(canonical, f.apiVersion());
                    appendCanonical(canonical, f.artifactReference());
                    appendCanonical(canonical, f.expectedSha256());
                    appendCanonical(canonical, f.observedSha256());
                    appendCanonical(canonical, f.expectedContentLength());
                    appendCanonical(canonical, f.observedContentLength());
                    appendCanonical(canonical, f.observedContentType());
                    appendCanonical(canonical, f.observedLastModified());
                });
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                    .digest(canonical.toString().getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException("SHA-256 is unavailable", impossible);
        }
    }

    /** Length-prefixed canonical fields prevent delimiter and null-value ambiguity. */
    private static void appendCanonical(StringBuilder target, Object value) {
        if (value == null) {
            target.append("-1:");
            return;
        }
        String encoded = value.toString();
        target.append(encoded.length()).append(':').append(encoded);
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
        return finish(tenant, runId, expectedRevision, terminalState, failureCode, completedAt, null);
    }

    @Override
    public Uni<Void> finish(TenantId tenant, UUID runId, long expectedRevision, RunState terminalState,
                            String failureCode, Instant completedAt, UUID fencingToken) {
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
                       SET state=?, failure_code=?, completed_at=?, lease_owner=NULL, lease_token=NULL, lease_expires_at=NULL, revision=revision+1
                     WHERE provider_tenant_id=? AND run_id=? AND state='RUNNING' AND revision=?
                       AND ((lease_token IS NULL AND CAST(? AS UUID) IS NULL)
                            OR (lease_token=? AND lease_expires_at > clock_timestamp()))
                    """)) {
                statement.setString(1, terminalState.name());
                statement.setString(2, failureCode);
                statement.setTimestamp(3, Timestamp.from(completedAt));
                statement.setObject(4, tenant.value());
                statement.setObject(5, runId);
                statement.setLong(6, expectedRevision);
                statement.setObject(7, fencingToken); statement.setObject(8, fencingToken);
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
