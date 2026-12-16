package tech.kayys.numou.developer.apicatalog.postgres;

import io.smallrye.mutiny.Uni;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import tech.kayys.numou.developer.apicatalog.application.port.ApiArtifactRegistryInventory;
import tech.kayys.numou.developer.apicatalog.application.reconciliation.RegistryArtifactEntry;
import tech.kayys.numou.foundation.domain.tenant.TenantId;

import java.nio.charset.StandardCharsets;
import java.sql.Array;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collection;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/** PostgreSQL implementation of the tenant-scoped registry reconciliation read model. */
@ApplicationScoped
public final class PostgresApiArtifactRegistryInventory implements ApiArtifactRegistryInventory {
    private static final int MAX_PAGE_SIZE = 1000;
    private static final int MAX_CURSOR_LENGTH = 2048;
    private final ApiCatalogJdbcTransactionManager transactions;

    @Inject
    public PostgresApiArtifactRegistryInventory(ApiCatalogJdbcTransactionManager transactions) {
        this.transactions = Objects.requireNonNull(transactions, "transactions");
    }

    @Override
    public Uni<Page> inventory(TenantId tenant, int pageSize, String continuationCursor) {
        Objects.requireNonNull(tenant, "tenant");
        if (pageSize < 1 || pageSize > MAX_PAGE_SIZE) {
            return Uni.createFrom().failure(new IllegalArgumentException("pageSize must be between 1 and 1000"));
        }
        final String afterReference;
        try {
            afterReference = decodeCursor(continuationCursor);
        } catch (RuntimeException invalid) {
            return Uni.createFrom().failure(invalid);
        }

        return transactions.withTenant(tenant, connection -> {
            String sql = afterReference == null ? """
                    SELECT product_id, api_version, artifact_reference, sha256, content_length
                      FROM developer_api_artifacts
                     WHERE provider_tenant_id=? AND lifecycle_state <> 'DELETED'
                     ORDER BY artifact_reference ASC
                     LIMIT ?
                    """ : """
                    SELECT product_id, api_version, artifact_reference, sha256, content_length
                      FROM developer_api_artifacts
                     WHERE provider_tenant_id=? AND lifecycle_state <> 'DELETED'
                       AND artifact_reference > ?
                     ORDER BY artifact_reference ASC
                     LIMIT ?
                    """;
            try (PreparedStatement statement = connection.prepareStatement(sql)) {
                statement.setObject(1, tenant.value());
                if (afterReference == null) statement.setInt(2, pageSize + 1);
                else {
                    statement.setString(2, afterReference);
                    statement.setInt(3, pageSize + 1);
                }
                List<RegistryArtifactEntry> rows = new ArrayList<>();
                try (ResultSet result = statement.executeQuery()) {
                    while (result.next()) {
                        long length = result.getLong("content_length");
                        Long contentLength = result.wasNull() ? null : length;
                        rows.add(new RegistryArtifactEntry(result.getObject("product_id", java.util.UUID.class),
                                result.getString("api_version"), result.getString("artifact_reference"),
                                result.getString("sha256"), contentLength));
                    }
                }
                String next = null;
                if (rows.size() > pageSize) {
                    rows.remove(rows.size() - 1);
                    next = encodeCursor(rows.getLast().artifactReference());
                }
                return new Page(rows, next);
            }
        });
    }

    @Override
    public Uni<Set<String>> findRegisteredReferences(TenantId tenant, Collection<String> artifactReferences) {
        Objects.requireNonNull(tenant, "tenant");
        Objects.requireNonNull(artifactReferences, "artifactReferences");
        if (artifactReferences.size() > MAX_PAGE_SIZE) {
            return Uni.createFrom().failure(new IllegalArgumentException("Membership lookup exceeds 1,000 references"));
        }
        LinkedHashSet<String> references = new LinkedHashSet<>();
        for (String reference : artifactReferences) {
            if (reference == null || reference.isBlank() || reference.length() > 1024) {
                return Uni.createFrom().failure(new IllegalArgumentException("Invalid artifact reference"));
            }
            if (!references.add(reference)) {
                return Uni.createFrom().failure(new IllegalArgumentException("Duplicate artifact reference"));
            }
        }
        if (references.isEmpty()) return Uni.createFrom().item(Set.of());

        return transactions.withTenant(tenant, connection -> {
            try (PreparedStatement statement = connection.prepareStatement("""
                    SELECT artifact_reference
                      FROM developer_api_artifacts
                     WHERE provider_tenant_id=?
                       AND lifecycle_state <> 'DELETED'
                       AND artifact_reference = ANY (?)
                    """)) {
                statement.setObject(1, tenant.value());
                Array values = connection.createArrayOf("text", references.toArray(String[]::new));
                try {
                    statement.setArray(2, values);
                    Set<String> found = new LinkedHashSet<>();
                    try (ResultSet result = statement.executeQuery()) {
                        while (result.next()) found.add(result.getString(1));
                    }
                    return Set.copyOf(found);
                } finally {
                    values.free();
                }
            }
        });
    }

    private static String encodeCursor(String reference) {
        return Base64.getUrlEncoder().withoutPadding()
                .encodeToString(reference.getBytes(StandardCharsets.UTF_8));
    }

    private static String decodeCursor(String cursor) {
        if (cursor == null) return null;
        if (cursor.isBlank() || cursor.length() > MAX_CURSOR_LENGTH
                || !cursor.matches("[A-Za-z0-9_-]+")) {
            throw new IllegalArgumentException("Invalid registry continuation cursor");
        }
        byte[] decoded = Base64.getUrlDecoder().decode(cursor);
        String reference = new String(decoded, StandardCharsets.UTF_8);
        if (reference.isBlank() || reference.length() > 1024
                || !encodeCursor(reference).equals(cursor)) {
            throw new IllegalArgumentException("Invalid registry continuation cursor");
        }
        return reference;
    }
}
