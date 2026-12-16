package tech.kayys.numou.developer.apicatalog.application.reconciliation;

import java.util.UUID;

/** Immutable discrepancy projection ready for persistence in the M5l reconciliation ledger. */
public record ArtifactReconciliationFinding(
        String findingKey,
        FindingType findingType,
        UUID productId,
        String apiVersion,
        String artifactReference,
        String expectedSha256,
        String observedSha256,
        Long expectedContentLength,
        Long observedContentLength,
        String observedContentType,
        java.time.Instant observedLastModified) {

    public enum FindingType {
        OBJECT_MISSING, DIGEST_MISMATCH, METADATA_MISMATCH, UNREGISTERED_OBJECT
    }
}
