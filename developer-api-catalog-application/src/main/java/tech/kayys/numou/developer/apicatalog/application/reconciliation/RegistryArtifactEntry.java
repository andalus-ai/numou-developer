package tech.kayys.numou.developer.apicatalog.application.reconciliation;

import java.util.Locale;
import java.util.Objects;
import java.util.UUID;

/** One bounded registry artifact projection; nullable content length means the registry has no recorded value. */
public record RegistryArtifactEntry(
        UUID productId,
        String apiVersion,
        String artifactReference,
        String sha256,
        Long contentLength) {
    public RegistryArtifactEntry {
        Objects.requireNonNull(productId, "productId");
        apiVersion = required(apiVersion, "apiVersion", 80);
        artifactReference = required(artifactReference, "artifactReference", 1024);
        sha256 = required(sha256, "sha256").toLowerCase(Locale.ROOT);
        if (!sha256.matches("[a-f0-9]{64}")) {
            throw new IllegalArgumentException("sha256 must be a 64-character hexadecimal digest");
        }
        if (contentLength != null && contentLength < 0) {
            throw new IllegalArgumentException("contentLength must be non-negative when present");
        }
    }

    private static String required(String value, String field) {
        return required(value, field, Integer.MAX_VALUE);
    }
    private static String required(String value, String field, int max) {
        Objects.requireNonNull(value, field);
        String normalized = value.trim();
        if (normalized.isEmpty() || normalized.length() > max) {
            throw new IllegalArgumentException("Invalid " + field);
        }
        return normalized;
    }
}
