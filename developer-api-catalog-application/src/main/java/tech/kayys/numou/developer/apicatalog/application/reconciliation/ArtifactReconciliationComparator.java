package tech.kayys.numou.developer.apicatalog.application.reconciliation;

import jakarta.enterprise.context.ApplicationScoped;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.*;

/**
 * Compares independently paginated sources without assuming their cursors align.
 * The registry page is checked against per-reference storage HEAD results; each storage
 * inventory page is checked against tenant-scoped registry membership lookups.
 * This class is read-only and never changes artifact lifecycle or storage state.
 */
@ApplicationScoped
public final class ArtifactReconciliationComparator {
    public static final int MAX_PAGE_SIZE = 1000;

    public List<ArtifactReconciliationFinding> compare(
            UUID tenantId,
            Collection<RegistryArtifactEntry> registryPage,
            Map<String, StorageArtifactEntry> storageHeadByReference,
            Collection<StorageArtifactEntry> storageInventoryPage,
            Set<String> registeredReferencesForInventoryPage) {
        Objects.requireNonNull(tenantId, "tenantId");
        List<RegistryArtifactEntry> registry = bounded(registryPage, "registryPage");
        Map<String, StorageArtifactEntry> heads = boundedMap(storageHeadByReference, "storageHeadByReference");
        List<StorageArtifactEntry> inventory = boundedStorage(storageInventoryPage);
        Set<String> registered = boundedSet(registeredReferencesForInventoryPage);

        Set<String> registryRefs = new HashSet<>();
        for (RegistryArtifactEntry entry : registry) {
            if (!registryRefs.add(entry.artifactReference())) {
                throw new IllegalArgumentException("Duplicate registry artifact reference in page");
            }
        }
        Set<String> inventoryRefs = new HashSet<>();
        for (StorageArtifactEntry entry : inventory) {
            if (!inventoryRefs.add(entry.artifactReference())) {
                throw new IllegalArgumentException("Duplicate storage artifact reference in page");
            }
        }
        if (!inventoryRefs.containsAll(registered)) {
            throw new IllegalArgumentException("Registry membership result contains references outside the storage inventory page");
        }
        for (Map.Entry<String, StorageArtifactEntry> head : heads.entrySet()) {
            if (!registryRefs.contains(head.getKey()) || !head.getKey().equals(head.getValue().artifactReference())) {
                throw new IllegalArgumentException("Storage HEAD results must match references from the registry page");
            }
        }

        List<ArtifactReconciliationFinding> findings = new ArrayList<>();
        for (RegistryArtifactEntry expected : registry) {
            StorageArtifactEntry observed = heads.get(expected.artifactReference());
            if (observed == null) {
                findings.add(finding(tenantId, ArtifactReconciliationFinding.FindingType.OBJECT_MISSING, expected, null));
            } else if (!expected.artifactReference().equals(observed.artifactReference())) {
                throw new IllegalArgumentException("Storage HEAD result reference does not match requested registry artifact");
            } else if (observed.sha256() != null && !expected.sha256().equals(observed.sha256())) {
                findings.add(finding(tenantId, ArtifactReconciliationFinding.FindingType.DIGEST_MISMATCH, expected, observed));
            } else if (expected.contentLength() != null && expected.contentLength() != observed.contentLength()) {
                findings.add(finding(tenantId, ArtifactReconciliationFinding.FindingType.METADATA_MISMATCH, expected, observed));
            }
        }
        for (StorageArtifactEntry observed : inventory) {
            if (!registered.contains(observed.artifactReference())) {
                findings.add(finding(tenantId, observed));
            }
        }
        return List.copyOf(findings);
    }

    private static List<RegistryArtifactEntry> bounded(Collection<RegistryArtifactEntry> page, String name) {
        Objects.requireNonNull(page, name);
        if (page.size() > MAX_PAGE_SIZE) throw new IllegalArgumentException(name + " exceeds maximum page size");
        return List.copyOf(page);
    }
    private static List<StorageArtifactEntry> boundedStorage(Collection<StorageArtifactEntry> page) {
        Objects.requireNonNull(page, "storageInventoryPage");
        if (page.size() > MAX_PAGE_SIZE) throw new IllegalArgumentException("storageInventoryPage exceeds maximum page size");
        return List.copyOf(page);
    }
    private static Map<String, StorageArtifactEntry> boundedMap(Map<String, StorageArtifactEntry> map, String name) {
        Objects.requireNonNull(map, name);
        if (map.size() > MAX_PAGE_SIZE) throw new IllegalArgumentException(name + " exceeds maximum page size");
        return Map.copyOf(map);
    }
    private static Set<String> boundedSet(Set<String> refs) {
        Objects.requireNonNull(refs, "registeredReferencesForInventoryPage");
        if (refs.size() > MAX_PAGE_SIZE) throw new IllegalArgumentException("registeredReferencesForInventoryPage exceeds maximum page size");
        return Set.copyOf(refs);
    }

    private static ArtifactReconciliationFinding finding(UUID tenant,
            ArtifactReconciliationFinding.FindingType type, RegistryArtifactEntry expected, StorageArtifactEntry observed) {
        return new ArtifactReconciliationFinding(key(tenant, expected.artifactReference()), type,
                expected.productId(), expected.apiVersion(), expected.artifactReference(), expected.sha256(),
                observed == null ? null : observed.sha256(), expected.contentLength(),
                observed == null ? null : observed.contentLength(),
                observed == null ? null : observed.contentType(), observed == null ? null : observed.lastModified());
    }
    private static ArtifactReconciliationFinding finding(UUID tenant, StorageArtifactEntry observed) {
        var type = ArtifactReconciliationFinding.FindingType.UNREGISTERED_OBJECT;
        return new ArtifactReconciliationFinding(key(tenant, observed.artifactReference()), type,
                null, null, observed.artifactReference(), null, observed.sha256(), null,
                observed.contentLength(), observed.contentType(), observed.lastModified());
    }
    /** Stable across finding-type transitions so subsequent observations update one ledger identity. */
    private static String key(UUID tenant, String reference) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            String canonical = tenant + "\n" + reference;
            return HexFormat.of().formatHex(digest.digest(canonical.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException("SHA-256 is required by the Java runtime", impossible);
        }
    }
}
