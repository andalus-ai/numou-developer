package tech.kayys.numou.developer.apicatalog.integration.openapi;

import org.junit.jupiter.api.Test;
import tech.kayys.numou.documents.storage.spi.DocumentStorage;
import tech.kayys.numou.documents.storage.spi.StorageInventoryPage;
import tech.kayys.numou.documents.storage.spi.StorageInventoryRequest;
import tech.kayys.numou.documents.storage.spi.StorageKey;
import tech.kayys.numou.documents.storage.spi.StoredObjectMetadata;
import tech.kayys.numou.foundation.domain.tenant.TenantId;

import java.io.IOException;
import java.time.Instant;
import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

class DocumentStorageApiArtifactInventoryTest {
    private static final String DIGEST = "a".repeat(64);

    @Test
    void inventoryIsBoundedToApiCatalogTenantPrefixAndPreservesOpaqueCursor() throws Exception {
        DocumentStorage storage = mock(DocumentStorage.class);
        TenantId tenant = TenantId.generate();
        String tenantValue = tenant.value().toString();
        when(storage.inventory(any())).thenAnswer(invocation -> {
            StorageInventoryRequest request = invocation.getArgument(0);
            assertThat(request.tenantId()).isEqualTo(tenantValue);
            assertThat(request.objectIdPrefix()).isEqualTo("api-catalog/");
            assertThat(request.pageSize()).isEqualTo(25);
            assertThat(request.continuationToken()).isEqualTo("opaque-token");
            return new StorageInventoryPage(List.of(metadata(tenantValue, "api-catalog/payments/1.0.0/" + DIGEST + ".openapi")), "next-token");
        });

        var page = new DocumentStorageApiArtifactInventory(storage)
                .inventory(tenant, 25, "opaque-token").await().indefinitely();

        assertThat(page.objects()).hasSize(1);
        assertThat(page.objects().getFirst().artifactReference())
                .isEqualTo("s3://api-catalog/payments/1.0.0/" + DIGEST + ".openapi");
        assertThat(page.continuationCursor()).isEqualTo("next-token");
        verify(storage, never()).delete(any());
    }

    @Test
    void headDistinguishesConfirmedAbsenceFromProviderFailure() throws Exception {
        DocumentStorage storage = mock(DocumentStorage.class);
        TenantId tenant = TenantId.generate();
        String reference = "s3://api-catalog/payments/1.0.0/" + DIGEST + ".openapi";
        when(storage.head(any())).thenReturn(Optional.empty());
        var adapter = new DocumentStorageApiArtifactInventory(storage);
        assertThat(adapter.head(tenant, reference).await().indefinitely()).isEmpty();

        when(storage.head(any())).thenThrow(new IOException("provider unavailable"));
        assertThatThrownBy(() -> adapter.head(tenant, reference).await().indefinitely())
                .hasRootCauseInstanceOf(IOException.class);
    }

    @Test
    void rejectsReferencesOutsideCatalogNamespace() {
        DocumentStorage storage = mock(DocumentStorage.class);
        TenantId tenant = TenantId.generate();
        var adapter = new DocumentStorageApiArtifactInventory(storage);
        assertThatThrownBy(() -> adapter.head(tenant, "s3://other-bucket/object")
                .await().indefinitely()).isInstanceOf(IllegalArgumentException.class);
        verifyNoInteractions(storage);
    }

    @Test
    void rejectsProviderInventoryEntriesOutsideRequestedTenant() throws Exception {
        DocumentStorage storage = mock(DocumentStorage.class);
        TenantId tenant = TenantId.generate();
        when(storage.inventory(any())).thenReturn(new StorageInventoryPage(
                List.of(metadata("another-tenant", "api-catalog/payments/1.0.0/" + DIGEST + ".openapi")), null));
        assertThatThrownBy(() -> new DocumentStorageApiArtifactInventory(storage)
                .inventory(tenant, 10, null).await().indefinitely())
                .isInstanceOf(IllegalStateException.class);
    }

    private static StoredObjectMetadata metadata(String tenant, String objectId) {
        return new StoredObjectMetadata(new StorageKey(tenant, objectId), 128,
                "application/yaml", DIGEST, Instant.parse("2026-12-01T00:00:00Z"), null);
    }
}
