package tech.kayys.numou.developer.apicatalog.application.reconciliation;

import org.junit.jupiter.api.Test;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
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
    void reportsMissingDigestMetadataAndUnregisteredObjectsAcrossIndependentPages() {
        var registry = List.of(registry("missing", DIGEST_A, 10), registry("digest", DIGEST_A, 10),
                registry("length", DIGEST_A, 10), registry("same", DIGEST_A, 10));
        var heads = Map.of("digest", storage("digest", DIGEST_B, 10),
                "length", storage("length", DIGEST_A, 11), "same", storage("same", DIGEST_A, 10));
        var inventory = List.of(storage("digest", DIGEST_B, 10), storage("length", DIGEST_A, 11),
                storage("same", DIGEST_A, 10), storage("orphan", DIGEST_B, 5));
        var findings = comparator.compare(TENANT, registry, heads, inventory, Set.of("digest", "length", "same"));
        assertThat(findings).extracting(ArtifactReconciliationFinding::findingType)
                .containsExactlyInAnyOrder(ArtifactReconciliationFinding.FindingType.OBJECT_MISSING,
                        ArtifactReconciliationFinding.FindingType.DIGEST_MISMATCH,
                        ArtifactReconciliationFinding.FindingType.METADATA_MISMATCH,
                        ArtifactReconciliationFinding.FindingType.UNREGISTERED_OBJECT);
        assertThat(findings).extracting(ArtifactReconciliationFinding::artifactReference)
                .containsExactlyInAnyOrder("missing", "digest", "length", "orphan");
    }

    @Test
    void findingKeysAreStableAcrossTypeTransitionsAndIsolatedAcrossTenants() {
        var missing = comparator.compare(TENANT, List.of(registry("artifact", DIGEST_A, 10)),
                Map.of(), List.of(), Set.of()).getFirst();
        var mismatch = comparator.compare(TENANT, List.of(registry("artifact", DIGEST_A, 10)),
                Map.of("artifact", storage("artifact", DIGEST_B, 10)), List.of(), Set.of()).getFirst();
        var otherTenant = comparator.compare(UUID.randomUUID(), List.of(registry("artifact", DIGEST_A, 10)),
                Map.of(), List.of(), Set.of()).getFirst();
        assertThat(missing.findingKey()).isEqualTo(mismatch.findingKey());
        assertThat(missing.findingKey()).isNotEqualTo(otherTenant.findingKey());
        assertThat(missing.findingKey()).hasSize(64);
    }

    @Test
    void doesNotReportVerifiedObjectsOrTreatMissingDigestAsMismatch() {
        var findings = comparator.compare(TENANT, List.of(registry("same", DIGEST_A, 10)),
                Map.of("same", storage("same", null, 10)), List.of(storage("same", null, 10)), Set.of("same"));
        assertThat(findings).isEmpty();
    }

    @Test
    void rejectsDuplicateReferencesAndOutOfPageLookupResults() {
        assertThatThrownBy(() -> comparator.compare(TENANT,
                List.of(registry("duplicate", DIGEST_A, 10), registry("duplicate", DIGEST_B, 10)),
                Map.of(), List.of(), Set.of()))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("Duplicate registry");
        assertThatThrownBy(() -> comparator.compare(TENANT, List.of(), Map.of(),
                List.of(storage("duplicate", DIGEST_A, 10), storage("duplicate", DIGEST_B, 10)),
                Set.of("duplicate")))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("Duplicate storage");
        assertThatThrownBy(() -> comparator.compare(TENANT, List.of(registry("registered", DIGEST_A, 10)),
                Map.of("not-in-page", storage("not-in-page", DIGEST_A, 10)), List.of(), Set.of()))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("HEAD results");
    }

    @Test
    void enforcesBoundedPagesAndMembershipLookups() {
        var oversized = java.util.stream.IntStream.range(0, ArtifactReconciliationComparator.MAX_PAGE_SIZE + 1)
                .mapToObj(i -> registry("artifact-" + i, DIGEST_A, i)).toList();
        assertThatThrownBy(() -> comparator.compare(TENANT, oversized, Map.of(), List.of(), Set.of()))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("maximum page size");
        assertThatThrownBy(() -> comparator.compare(TENANT, List.of(), Map.of(),
                List.of(storage("page-item", DIGEST_A, 1)), Set.of("not-in-page")))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("outside the storage inventory page");
    }


    @Test
    void doesNotCompareContentLengthWhenRegistryHasNoRecordedValue() {
        var expected = new RegistryArtifactEntry(PRODUCT, "v1", "unknown-length", DIGEST_A, null);
        var observed = storage("unknown-length", DIGEST_A, 8192);
        var findings = comparator.compare(TENANT, List.of(expected),
                Map.of("unknown-length", observed), List.of(), Set.of());
        assertThat(findings).isEmpty();
    }

    private static RegistryArtifactEntry registry(String reference, String digest, long length) {
        return new RegistryArtifactEntry(PRODUCT, "v1", reference, digest, length);
    }
    private static StorageArtifactEntry storage(String reference, String digest, long length) {
        return new StorageArtifactEntry(reference, digest, length, "application/yaml", Instant.EPOCH);
    }
}
