package tech.kayys.numou.developer.apicatalog.application.reconciliation;

import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.Locale;
import java.util.Objects;
import java.util.UUID;

/** Deterministic bounded retry policy; never persists exception messages or provider payloads. */
public final class ReconciliationRetryPolicy {
    public static final int MAX_ATTEMPTS = 10;
    public static final Duration BASE_DELAY = Duration.ofSeconds(5);
    public static final Duration MAX_DELAY = Duration.ofMinutes(15);

    public record Decision(String failureCode, Instant retryAt, boolean terminal, int nextAttempt) { }

    public Decision decide(UUID runId, int priorFailures, Throwable failure, Instant failedAt) {
        Objects.requireNonNull(runId);
        Objects.requireNonNull(failure);
        Objects.requireNonNull(failedAt);
        if (priorFailures < 0) throw new IllegalArgumentException("Prior failure count cannot be negative");

        String failureCode = safeCode(failure);
        int nextAttempt = priorFailures + 1;
        boolean permanent = isPermanent(failure);
        boolean terminal = permanent || nextAttempt >= MAX_ATTEMPTS;
        if (terminal) return new Decision(failureCode, failedAt, true, nextAttempt);

        long exponential = BASE_DELAY.toMillis() * (1L << Math.min(priorFailures, 8));
        long capped = Math.min(exponential, MAX_DELAY.toMillis());
        // Stable per run/attempt jitter spreads synchronized tenants without random retry drift.
        int jitterPercent = Math.floorMod(runId.hashCode() ^ nextAttempt, 21);
        long delayMillis = capped + (capped * jitterPercent / 100);
        delayMillis = Math.min(delayMillis, MAX_DELAY.toMillis());
        return new Decision(failureCode, failedAt.plusMillis(delayMillis), false, nextAttempt);
    }

    private static boolean isPermanent(Throwable failure) {
        for (Throwable current = failure; current != null; current = current.getCause()) {
            if (current instanceof IllegalArgumentException || current instanceof SecurityException
                    || current instanceof UnsupportedOperationException) return true;
            if (current instanceof SQLException sql) {
                String state = sql.getSQLState();
                if (state != null && (state.startsWith("22") || state.startsWith("23")
                        || state.startsWith("28") || state.startsWith("42"))) return true;
            }
        }
        return false;
    }

    private static String safeCode(Throwable failure) {
        String simple = failure.getClass().getSimpleName();
        if (simple == null || simple.isBlank()) simple = "RECONCILIATION_FAILURE";
        String normalized = simple.replaceAll("([A-Z]+)([A-Z][a-z])", "$1_$2")
                .replaceAll("([a-z0-9])([A-Z])", "$1_$2")
                .toUpperCase(Locale.ROOT).replaceAll("[^A-Z0-9_]", "_");
        return normalized.length() <= 120 ? normalized : normalized.substring(0, 120);
    }
}
