package tech.kayys.numou.developer.apicatalog.integration.openapi;

import io.smallrye.mutiny.Uni;
import io.smallrye.mutiny.infrastructure.Infrastructure;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import tech.kayys.numou.developer.apicatalog.application.port.ApiArtifactStorageInventory;
import tech.kayys.numou.developer.apicatalog.application.reconciliation.StorageArtifactEntry;
import tech.kayys.numou.documents.storage.spi.DocumentStorage;
import tech.kayys.numou.documents.storage.spi.StorageInventoryRequest;
import tech.kayys.numou.documents.storage.spi.StorageKey;
import tech.kayys.numou.foundation.domain.tenant.TenantId;

import java.io.IOException;
import java.net.URI;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Optional;

/**
 * Provider-neutral, read-only API catalog inventory adapter. It deliberately exposes
 * only the api-catalog namespace and never turns provider errors into missing objects.
 */
@ApplicationScoped
public final class DocumentStorageApiArtifactInventory implements ApiArtifactStorageInventory {
    private static final String PREFIX = "api-catalog/";
    private static final String REFERENCE_PREFIX = "s3://api-catalog/";
    private final DocumentStorage storage;

    @Inject
    public DocumentStorageApiArtifactInventory(DocumentStorage storage) {
        this.storage = Objects.requireNonNull(storage, "storage");
    }

    @Override
    public Uni<Page> inventory(TenantId tenant, int pageSize, String continuationCursor) {
        Objects.requireNonNull(tenant, "tenant");
        if (pageSize < 1 || pageSize > 1000) {
            return Uni.createFrom().failure(new IllegalArgumentException("pageSize must be between 1 and 1000"));
        }
        return Uni.createFrom().item(() -> {
            try {
                var page = storage.inventory(new StorageInventoryRequest(
                        tenant.value().toString(), PREFIX, pageSize, continuationCursor));
                if (page.objects().size() > pageSize) {
                    throw new IllegalStateException("Storage provider exceeded the requested inventory page size");
                }
                List<StorageArtifactEntry> entries = page.objects().stream().map(metadata -> {
                    if (!tenant.value().toString().equals(metadata.key().tenantId())
                            || !metadata.key().objectId().startsWith(PREFIX)) {
                        throw new IllegalStateException("Storage provider returned an object outside the requested tenant namespace");
                    }
                    return new StorageArtifactEntry(REFERENCE_PREFIX
                            + metadata.key().objectId().substring(PREFIX.length()),
                            metadata.sha256().orElse(null), metadata.contentLength(),
                            metadata.contentType().orElse(null), metadata.lastModified().orElse(null));
                }).toList();
                return new Page(entries, page.nextContinuationToken());
            } catch (IOException failure) {
                throw new IllegalStateException("API artifact storage inventory failed", failure);
            }
        }).runSubscriptionOn(Infrastructure.getDefaultWorkerPool());
    }

    @Override
    public Uni<Optional<StorageArtifactEntry>> head(TenantId tenant, String artifactReference) {
        Objects.requireNonNull(tenant, "tenant");
        final StorageKey key;
        try {
            key = keyFor(tenant, artifactReference);
        } catch (RuntimeException invalid) {
            return Uni.createFrom().failure(invalid);
        }
        return Uni.createFrom().item(() -> {
            try {
                var result = storage.head(key);
                if (result.isEmpty()) return Optional.<StorageArtifactEntry>empty();
                var metadata = result.get();
                if (!tenant.value().toString().equals(metadata.key().tenantId())
                        || !key.objectId().equals(metadata.key().objectId())) {
                    throw new IllegalStateException("Storage provider returned metadata for a different object key");
                }
                return Optional.of(new StorageArtifactEntry(artifactReference,
                        metadata.sha256().orElse(null), metadata.contentLength(),
                        metadata.contentType().orElse(null), metadata.lastModified().orElse(null)));
            } catch (IOException failure) {
                throw new IllegalStateException("API artifact storage HEAD failed", failure);
            }
        }).runSubscriptionOn(Infrastructure.getDefaultWorkerPool());
    }

    private static StorageKey keyFor(TenantId tenant, String reference) {
        URI uri = URI.create(Objects.requireNonNull(reference, "artifactReference"));
        String scheme = uri.getScheme() == null ? "" : uri.getScheme().toLowerCase(Locale.ROOT);
        if (!(scheme.equals("s3") || scheme.equals("rustfs")) || !"api-catalog".equals(uri.getHost())
                || uri.getUserInfo() != null || uri.getQuery() != null || uri.getFragment() != null
                || uri.getPort() != -1 || uri.getRawPath() == null
                || !uri.getRawPath().matches("/[A-Za-z0-9][A-Za-z0-9._-]{0,127}/[A-Za-z0-9][A-Za-z0-9._-]{0,127}/[a-fA-F0-9]{64}\\.openapi")) {
            throw new IllegalArgumentException("Unsupported or unsafe API artifact reference");
        }
        return new StorageKey(tenant.value().toString(), "api-catalog" + uri.getRawPath());
    }
}
