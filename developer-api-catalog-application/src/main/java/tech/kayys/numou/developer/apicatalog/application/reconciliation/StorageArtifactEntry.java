package tech.kayys.numou.developer.apicatalog.application.reconciliation;

import java.time.Instant;
import java.util.Locale;
import java.util.Objects;

/** Provider-neutral storage inventory projection. */
public record StorageArtifactEntry(
        String artifactReference,
        String sha256,
        long contentLength,
        String contentType,
        Instant lastModified) {
    public StorageArtifactEntry {
        Objects.requireNonNull(artifactReference, "artifactReference");
        artifactReference = artifactReference.trim();
        if (artifactReference.isEmpty() || artifactReference.length() > 1024) {
            throw new IllegalArgumentException("Invalid artifactReference");
        }
        if (sha256 != null && !sha256.isBlank()) {
            sha256 = sha256.trim().toLowerCase(Locale.ROOT);
            if (!sha256.matches("[a-f0-9]{64}")) {
                throw new IllegalArgumentException("sha256 must be a 64-character hexadecimal digest");
            }
        } else {
            sha256 = null;
        }
        if (contentLength < 0) throw new IllegalArgumentException("contentLength must be non-negative");
        if (contentType != null) {
            contentType = contentType.trim();
            if (contentType.isEmpty()) contentType = null;
            else if (contentType.length() > 160) {
                throw new IllegalArgumentException("contentType exceeds 160 characters");
            }
        }
    }
}
