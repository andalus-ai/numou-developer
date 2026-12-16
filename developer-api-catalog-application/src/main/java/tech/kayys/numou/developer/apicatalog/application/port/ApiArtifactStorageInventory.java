package tech.kayys.numou.developer.apicatalog.application.port;

import io.smallrye.mutiny.Uni;
import tech.kayys.numou.developer.apicatalog.application.reconciliation.StorageArtifactEntry;
import tech.kayys.numou.foundation.domain.tenant.TenantId;

import java.util.List;
import java.util.Optional;

/** Read-only, tenant-scoped storage view used by API artifact reconciliation. */
public interface ApiArtifactStorageInventory {
    record Page(List<StorageArtifactEntry> objects, String continuationCursor) {
        public Page {
            objects = List.copyOf(objects);
            if (objects.size() > 1000) throw new IllegalArgumentException("Storage page exceeds 1,000 objects");
            if (continuationCursor != null && continuationCursor.isBlank()) continuationCursor = null;
        }
    }

    Uni<Page> inventory(TenantId tenant, int pageSize, String continuationCursor);
    /** Empty means the provider positively confirmed that the key does not exist. */
    Uni<Optional<StorageArtifactEntry>> head(TenantId tenant, String artifactReference);
}
