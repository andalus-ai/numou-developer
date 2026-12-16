package tech.kayys.numou.developer.apicatalog.application.reconciliation;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.*;

/**
 * Compares one bounded registry page with one bounded storage page.
 * It is deliberately read-only: it emits discrepancy records and never changes artifact state.
 */
public final class ArtifactReconciliationComparator {
    public static final int MAX_PAGE_SIZE = 1000;

    public List<ArtifactReconciliationFinding> compare(
            UUID tenantId,
            Collection<RegistryArtifactEntry> registryPage,
            Collection<StorageArtifactEntry> storagePage) {
        Objects.requireNonNull(tenantId, "tenantId");
        List<RegistryArtifactEntry> registry = bounded(registryPage, "registryPage");
        List<StorageArtifactEntry> storage = boundedStorage(storagePage);

        Map<String, RegistryArtifactEntry> registeredByReference = new HashMap<>();
        for (RegistryArtifactEntry entry : registry) {
            if (registeredByReference.putIfAbsent(entry.artifactReference(), entry) != null) {
                throw new IllegalArgumentException("Duplicate registry artifact reference in page");
            }
        }
        Map<String, StorageArtifactEntry> storedByReference = new HashMap<>();
        for (StorageArtifactEntry entry : storage) {
            if (storedByReference.putIfAbsent(entry.artifactReference(), entry) != null) {
                throw new IllegalArgumentException("Duplicate storage artifact reference in page");
            }
        }

        List<ArtifactReconciliationFinding> findings = new ArrayList<>();
        for (RegistryArtifactEntry expected : registry) {
            StorageArtifactEntry observed = storedByReference.get(expected.artifactReference());
            if (observed == null) {
                findings.add(finding(tenantId, ArtifactReconciliationFinding.FindingType.OBJECT_MISSING,
                        expected, null));
            } else if (observed.sha256() != null && !expected.sha256().equals(observed.sha256())) {
                findings.add(finding(tenantId, ArtifactReconciliationFinding.FindingType.DIGEST_MISMATCH,
                        expected, observed));
            } else if (expected.contentLength() != observed.contentLength()) {
                findings.add(finding(tenantId, ArtifactReconciliationFinding.FindingType.METADATA_MISMATCH,
                        expected, observed));
            }
        }
        for (StorageArtifactEntry observed : storage) {
            if (!registeredByReference.containsKey(observed.artifactReference())) {
                findings.add(finding(tenantId, ArtifactReconciliationFinding.FindingType.UNREGISTERED_OBJECT,
                        observed));
            }
        }
        return List.copyOf(findings);
    }

    private static List<RegistryArtifactEntry> bounded(
            Collection<RegistryArtifactEntry> page, String name) {
        Objects.requireNonNull(page, name);
        if (page.size() > MAX_PAGE_SIZE) throw new IllegalArgumentException(name + " exceeds maximum page size");
        return List.copyOf(page);
    }

    private static List<StorageArtifactEntry> boundedStorage(Collection<StorageArtifactEntry> page) {
        Objects.requireNonNull(page, "storagePage");
        if (page.size() > MAX_PAGE_SIZE) throw new IllegalArgumentException("storagePage exceeds maximum page size");
        return List.copyOf(page);
    }

    private static ArtifactReconciliationFinding finding(UUID tenant,
            ArtifactReconciliationFinding.FindingType type, RegistryArtifactEntry expected,
            StorageArtifactEntry observed) {
        return new ArtifactReconciliationFinding(key(tenant, type, expected.artifactReference()), type,
                expected.productId(), expected.apiVersion(), expected.artifactReference(), expected.sha256(),
                observed == null ? null : observed.sha256(), expected.contentLength(),
                observed == null ? null : observed.contentLength(),
                observed == null ? null : observed.contentType(),
                observed == null ? null : observed.lastModified());
    }

    private static ArtifactReconciliationFinding finding(UUID tenant, StorageArtifactEntry observed) {
        var type = ArtifactReconciliationFinding.FindingType.UNREGISTERED_OBJECT;
        return new ArtifactReconciliationFinding(key(tenant, type, observed.artifactReference()), type,
                null, null, observed.artifactReference(), null, observed.sha256(), null,
                observed.contentLength(), observed.contentType(), observed.lastModified());
    }

    private static String key(UUID tenant, ArtifactReconciliationFinding.FindingType type, String reference) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            String canonical = tenant + "\n" + type.name() + "\n" + reference;
            return HexFormat.of().formatHex(digest.digest(canonical.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException("SHA-256 is required by the Java runtime", impossible);
        }
    }
}
