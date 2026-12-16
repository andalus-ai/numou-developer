package tech.kayys.numou.developer.apicatalog.application.port;

import io.smallrye.mutiny.Uni;
import tech.kayys.numou.developer.apicatalog.application.reconciliation.RegistryArtifactEntry;
import tech.kayys.numou.foundation.domain.tenant.TenantId;

import java.util.Collection;
import java.util.List;
import java.util.Set;

/** Tenant-scoped read model for API artifact reconciliation; independent of storage pagination. */
public interface ApiArtifactRegistryInventory {
    record Page(List<RegistryArtifactEntry> artifacts, String continuationCursor) {
        public Page {
            artifacts = List.copyOf(artifacts);
            if (artifacts.size() > 1000) {
                throw new IllegalArgumentException("Registry page exceeds 1,000 artifacts");
            }
            if (continuationCursor != null && continuationCursor.isBlank()) {
                continuationCursor = null;
            }
        }
    }

    Uni<Page> inventory(TenantId tenant, int pageSize, String continuationCursor);

    /** Returns only active registry references present in this bounded input collection. */
    Uni<Set<String>> findRegisteredReferences(TenantId tenant, Collection<String> artifactReferences);
}
