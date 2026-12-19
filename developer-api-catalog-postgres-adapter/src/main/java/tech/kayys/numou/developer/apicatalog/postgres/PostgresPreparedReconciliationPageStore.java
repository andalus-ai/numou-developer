package tech.kayys.numou.developer.apicatalog.postgres;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.smallrye.mutiny.Uni;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import tech.kayys.numou.developer.apicatalog.application.port.ArtifactReconciliationLedger.PageCommit;
import tech.kayys.numou.developer.apicatalog.application.port.ArtifactReconciliationLedger.PageSource;
import tech.kayys.numou.developer.apicatalog.application.port.PreparedReconciliationPageStore;
import tech.kayys.numou.foundation.domain.tenant.TenantId;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.HexFormat;
import java.util.Optional;
import java.util.Objects;
import java.util.UUID;

/** PostgreSQL write-ahead store for exact, bounded page payloads. */
@ApplicationScoped
public final class PostgresPreparedReconciliationPageStore implements PreparedReconciliationPageStore {
    private final ApiCatalogJdbcTransactionManager transactions;
    private final ObjectMapper mapper;

    @Inject
    public PostgresPreparedReconciliationPageStore(ApiCatalogJdbcTransactionManager transactions,
                                                    ObjectMapper mapper) {
        this.transactions = transactions;
        this.mapper = mapper;
    }

    @Override
    public Uni<Void> save(TenantId tenant, UUID fencingToken, PageCommit page) {
        if (tenant == null || fencingToken == null || page == null) {
            return Uni.createFrom().failure(new IllegalArgumentException("Tenant, fencing token and prepared page are required"));
        }
        try {
            String payload = mapper.writeValueAsString(page);
            String digest = evidenceDigest(page);
            return transactions.withTenant(tenant, connection -> {
                // Lock the run row so lease takeover and competing prepared-page writes serialize.
                try (PreparedStatement run = connection.prepareStatement("""
                        SELECT revision, state, registry_cursor, storage_cursor, lease_token,
                               lease_expires_at > clock_timestamp() AS lease_active
                          FROM developer_api_artifact_reconciliation_runs
                         WHERE provider_tenant_id=? AND run_id=?
                         FOR UPDATE
                        """)) {
                    run.setObject(1, tenant.value());
                    run.setObject(2, page.runId());
                    try (ResultSet rows = run.executeQuery()) {
                        if (!rows.next()) throw new IllegalArgumentException("Reconciliation run was not found");
                        String cursor = page.source() == PageSource.REGISTRY
                                ? rows.getString("registry_cursor") : rows.getString("storage_cursor");
                        UUID activeToken = rows.getObject("lease_token", UUID.class);
                        if (!"RUNNING".equals(rows.getString("state"))
                                || rows.getLong("revision") != page.expectedRevision()
                                || !fencingToken.equals(activeToken)
                                || !rows.getBoolean("lease_active")
                                || !Objects.equals(cursor, page.sourceCursor())) {
                            throw new PostgresApiProductRepository.OptimisticLockException(
                                    "Prepared page write is stale, unfenced, or no longer matches the source cursor");
                        }
                    }
                }
                try (PreparedStatement pending = connection.prepareStatement("""
                        SELECT 1
                          FROM developer_api_artifact_reconciliation_prepared_pages p
                         WHERE p.provider_tenant_id=? AND p.run_id=?
                           AND NOT (p.source=? AND p.idempotency_key=?)
                           AND NOT EXISTS (
                               SELECT 1 FROM developer_api_artifact_reconciliation_page_receipts r
                                WHERE r.provider_tenant_id=p.provider_tenant_id
                                  AND r.run_id=p.run_id AND r.source=p.source
                                  AND r.idempotency_key=p.idempotency_key
                           )
                         LIMIT 1
                        """)) {
                    pending.setObject(1, tenant.value());
                    pending.setObject(2, page.runId());
                    pending.setString(3, page.source().name());
                    pending.setString(4, page.idempotencyKey());
                    try (ResultSet rows = pending.executeQuery()) {
                        if (rows.next()) throw new IllegalStateException(
                                "Another prepared reconciliation page is already pending for this run");
                    }
                }
                try (PreparedStatement insert = connection.prepareStatement("""
                        INSERT INTO developer_api_artifact_reconciliation_prepared_pages
                            (provider_tenant_id, run_id, source, idempotency_key,
                             payload_sha256, page_payload, prepared_at)
                        VALUES (?, ?, ?, ?, ?, CAST(? AS JSONB), ?)
                        ON CONFLICT (provider_tenant_id, run_id, source, idempotency_key) DO NOTHING
                        """)) {
                    insert.setObject(1, tenant.value());
                    insert.setObject(2, page.runId());
                    insert.setString(3, page.source().name());
                    insert.setString(4, page.idempotencyKey());
                    insert.setString(5, digest);
                    insert.setString(6, payload);
                    insert.setTimestamp(7, java.sql.Timestamp.from(page.observedAt()));
                    insert.executeUpdate();
                }
                try (PreparedStatement select = connection.prepareStatement("""
                        SELECT payload_sha256
                          FROM developer_api_artifact_reconciliation_prepared_pages
                         WHERE provider_tenant_id=? AND run_id=? AND source=? AND idempotency_key=?
                        """)) {
                    select.setObject(1, tenant.value());
                    select.setObject(2, page.runId());
                    select.setString(3, page.source().name());
                    select.setString(4, page.idempotencyKey());
                    try (ResultSet rows = select.executeQuery()) {
                        if (!rows.next() || !digest.equals(rows.getString(1))) {
                            throw new IllegalArgumentException(
                                    "Prepared page idempotency key was reused for different evidence");
                        }
                    }
                }
                return null;
            });
        } catch (Exception failure) {
            return Uni.createFrom().failure(failure);
        }
    }

    @Override
    public Uni<Optional<PageCommit>> findPending(TenantId tenant, UUID runId) {
        if (tenant == null || runId == null) {
            return Uni.createFrom().failure(new IllegalArgumentException("Tenant and run are required"));
        }
        return transactions.withTenant(tenant, connection -> {
            try (PreparedStatement query = connection.prepareStatement("""
                    SELECT p.page_payload::text
                      FROM developer_api_artifact_reconciliation_prepared_pages p
                     WHERE p.provider_tenant_id=? AND p.run_id=?
                       AND NOT EXISTS (
                           SELECT 1
                             FROM developer_api_artifact_reconciliation_page_receipts r
                            WHERE r.provider_tenant_id=p.provider_tenant_id
                              AND r.run_id=p.run_id AND r.source=p.source
                              AND r.idempotency_key=p.idempotency_key
                       )
                     ORDER BY p.prepared_at, p.source, p.idempotency_key
                     LIMIT 1
                    """)) {
                query.setObject(1, tenant.value());
                query.setObject(2, runId);
                try (ResultSet rows = query.executeQuery()) {
                    if (!rows.next()) return Optional.empty();
                    try {
                        return Optional.of(mapper.readValue(rows.getString(1), PageCommit.class));
                    } catch (java.io.IOException failure) {
                        throw new IllegalStateException("Stored prepared reconciliation page is invalid", failure);
                    }
                }
            }
        }).onFailure().transform(failure -> failure instanceof RuntimeException
                ? failure : new IllegalStateException("Unable to read prepared reconciliation page", failure));
    }

    private String evidenceDigest(PageCommit page) throws Exception {
        JsonNode node = mapper.valueToTree(page);
        if (!(node instanceof ObjectNode object)) {
            throw new IllegalArgumentException("Prepared page must serialize as a JSON object");
        }
        // expectedRevision is a concurrency precondition, not evidence. A takeover may rebase
        // it after claiming a fresh fencing token without changing the prepared payload.
        object.remove("expectedRevision");
        byte[] canonical = mapper.writeValueAsBytes(object);
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(canonical));
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException("SHA-256 is unavailable", impossible);
        }
    }
}
