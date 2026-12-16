package tech.kayys.numou.developer.apicatalog.application.reconciliation;

import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ArtifactReconciliationComparatorTest {
    private static final UUID TENANT = UUID.fromString("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa");
    private static final UUID PRODUCT = UUID.fromString("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb");
    private static final String DIGEST_A = "a".repeat(64);
    private static final String DIGEST_B = "b".repeat(64);
    private final ArtifactReconciliationComparator comparator = new ArtifactReconciliationComparator();

    @Test
    void reportsMissingDigestMetadataAndUnregisteredObjects() {
        var registry = List.of(
                registry("missing", DIGEST_A, 10),
                registry("digest", DIGEST_A, 10),
                registry("length", DIGEST_A, 10),
                registry("same", DIGEST_A, 10));
        var storage = List.of(
                storage("digest", DIGEST_B, 10),
                storage("length", DIGEST_A, 11),
                storage("same", DIGEST_A, 10),
                storage("orphan", DIGEST_B, 5));

        var findings = comparator.compare(TENANT, registry, storage);

        assertThat(findings).extracting(ArtifactReconciliationFinding::findingType)
                .containsExactlyInAnyOrder(
                        ArtifactReconciliationFinding.FindingType.OBJECT_MISSING,
                        ArtifactReconciliationFinding.FindingType.DIGEST_MISMATCH,
                        ArtifactReconciliationFinding.FindingType.METADATA_MISMATCH,
                        ArtifactReconciliationFinding.FindingType.UNREGISTERED_OBJECT);
        assertThat(findings).extracting(ArtifactReconciliationFinding::artifactReference)
                .containsExactlyInAnyOrder("missing", "digest", "length", "orphan");
    }

    @Test
    void findingKeysAreStableForSameTenantAndReferenceButIsolatedAcrossTenants() {
        var first = comparator.compare(TENANT, List.of(registry("missing", DIGEST_A, 10)), List.of()).getFirst();
        var repeated = comparator.compare(TENANT, List.of(registry("missing", DIGEST_A, 10)), List.of()).getFirst();
        var otherTenant = comparator.compare(UUID.randomUUID(),
                List.of(registry("missing", DIGEST_A, 10)), List.of()).getFirst();

        assertThat(first.findingKey()).isEqualTo(repeated.findingKey());
        assertThat(first.findingKey()).isNotEqualTo(otherTenant.findingKey());
        assertThat(first.findingKey()).hasSize(64);
    }

    @Test
    void doesNotReportVerifiedObjectsOrTreatMissingDigestAsMismatch() {
        var findings = comparator.compare(TENANT,
                List.of(registry("same", DIGEST_A, 10)),
                List.of(storage("same", null, 10)));

        assertThat(findings).isEmpty();
    }

    @Test
    void rejectsDuplicateReferencesInsteadOfSilentlyOverwriting() {
        assertThatThrownBy(() -> comparator.compare(TENANT,
                List.of(registry("duplicate", DIGEST_A, 10), registry("duplicate", DIGEST_B, 10)),
                List.of()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Duplicate registry");

        assertThatThrownBy(() -> comparator.compare(TENANT, List.of(),
                List.of(storage("duplicate", DIGEST_A, 10), storage("duplicate", DIGEST_B, 10))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Duplicate storage");
    }

    @Test
    void enforcesBoundedPages() {
        var oversized = java.util.stream.IntStream.range(0, ArtifactReconciliationComparator.MAX_PAGE_SIZE + 1)
                .mapToObj(i -> registry("artifact-" + i, DIGEST_A, i))
                .toList();

        assertThatThrownBy(() -> comparator.compare(TENANT, oversized, List.of()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("maximum page size");
    }

    private static RegistryArtifactEntry registry(String reference, String digest, long length) {
        return new RegistryArtifactEntry(PRODUCT, "v1", reference, digest, length);
    }

    private static StorageArtifactEntry storage(String reference, String digest, long length) {
        return new StorageArtifactEntry(reference, digest, length, "application/yaml", Instant.EPOCH);
    }
}
