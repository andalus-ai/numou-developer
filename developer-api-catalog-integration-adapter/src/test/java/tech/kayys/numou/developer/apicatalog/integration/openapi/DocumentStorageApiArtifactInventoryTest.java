package tech.kayys.numou.developer.apicatalog.integration.openapi;

import org.junit.jupiter.api.Test;
import tech.kayys.numou.documents.storage.spi.*;
import tech.kayys.numou.foundation.domain.tenant.TenantId;

import java.io.IOException;
import java.io.InputStream;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.*;

class DocumentStorageApiArtifactInventoryTest {
    private static final String DIGEST = "a".repeat(64);

    @Test
    void inventoryIsBoundedToApiCatalogTenantPrefixAndPreservesOpaqueCursor() {
        TenantId tenant = TenantId.generate();
        FakeStorage storage = new FakeStorage();
        storage.inventoryPage = new StorageInventoryPage(List.of(metadata(
                tenant.value().toString(), "api-catalog/payments/1.0.0/" + DIGEST + ".openapi")), "next-token");

        var page = new DocumentStorageApiArtifactInventory(storage)
                .inventory(tenant, 25, "opaque-token").await().indefinitely();

        assertThat(storage.inventoryRequest.tenantId()).isEqualTo(tenant.value().toString());
        assertThat(storage.inventoryRequest.objectIdPrefix()).isEqualTo("api-catalog/");
        assertThat(storage.inventoryRequest.pageSize()).isEqualTo(25);
        assertThat(storage.inventoryRequest.continuationToken()).isEqualTo("opaque-token");
        assertThat(page.objects()).hasSize(1);
        assertThat(page.objects().getFirst().artifactReference())
                .isEqualTo("s3://api-catalog/payments/1.0.0/" + DIGEST + ".openapi");
        assertThat(page.continuationCursor()).isEqualTo("next-token");
        assertThat(storage.deleted.get()).isFalse();
    }

    @Test
    void headDistinguishesConfirmedAbsenceFromProviderFailure() {
        TenantId tenant = TenantId.generate();
        FakeStorage storage = new FakeStorage();
        String reference = "s3://api-catalog/payments/1.0.0/" + DIGEST + ".openapi";
        var adapter = new DocumentStorageApiArtifactInventory(storage);
        assertThat(adapter.head(tenant, reference).await().indefinitely()).isEmpty();

        storage.failure = new IOException("provider unavailable");
        assertThatThrownBy(() -> adapter.head(tenant, reference).await().indefinitely())
                .hasRootCauseInstanceOf(IOException.class);
    }

    @Test
    void rejectsReferencesOutsideCatalogNamespace() {
        FakeStorage storage = new FakeStorage();
        var adapter = new DocumentStorageApiArtifactInventory(storage);
        assertThatThrownBy(() -> adapter.head(TenantId.generate(), "s3://other-bucket/object")
                .await().indefinitely()).isInstanceOf(IllegalArgumentException.class);
        assertThat(storage.headKey.get()).isNull();
    }

    @Test
    void rejectsProviderInventoryEntriesOutsideRequestedTenant() {
        TenantId tenant = TenantId.generate();
        FakeStorage storage = new FakeStorage();
        storage.inventoryPage = new StorageInventoryPage(List.of(metadata(
                "another-tenant", "api-catalog/payments/1.0.0/" + DIGEST + ".openapi")), null);
        assertThatThrownBy(() -> new DocumentStorageApiArtifactInventory(storage)
                .inventory(tenant, 10, null).await().indefinitely())
                .isInstanceOf(IllegalStateException.class);
    }

    private static StoredObjectMetadata metadata(String tenant, String objectId) {
        return new StoredObjectMetadata(new StorageKey(tenant, objectId), 128,
                "application/yaml", DIGEST, Instant.parse("2026-12-01T00:00:00Z"), null);
    }

    private static final class FakeStorage implements DocumentStorage {
        StorageInventoryRequest inventoryRequest;
        StorageInventoryPage inventoryPage = new StorageInventoryPage(List.of(), null);
        final AtomicReference<StorageKey> headKey = new AtomicReference<>();
        final AtomicReference<IOException> unused = new AtomicReference<>();
        IOException failure;
        final java.util.concurrent.atomic.AtomicBoolean deleted = new java.util.concurrent.atomic.AtomicBoolean();

        @Override public StoredObjectMetadata put(StorageKey key, InputStream content, long length, String type, String sha) {
            throw new UnsupportedOperationException();
        }
        @Override public Optional<StoredObject> get(StorageKey key) { throw new UnsupportedOperationException(); }
        @Override public Optional<StoredObjectMetadata> head(StorageKey key) throws IOException {
            headKey.set(key);
            if (failure != null) throw failure;
            return Optional.empty();
        }
        @Override public StorageInventoryPage inventory(StorageInventoryRequest request) throws IOException {
            inventoryRequest = request;
            if (failure != null) throw failure;
            return inventoryPage;
        }
        @Override public boolean delete(StorageKey key) {
            deleted.set(true);
            throw new AssertionError("Reconciliation must never delete storage objects");
        }
    }
}
