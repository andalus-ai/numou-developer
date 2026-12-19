package tech.kayys.numou.developer.apicatalog.application.reconciliation;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.sql.SQLException;
import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class ReconciliationRetryPolicyTest {
    private final ReconciliationRetryPolicy policy = new ReconciliationRetryPolicy();
    private static final UUID RUN = UUID.fromString("9e3e42a8-c3f7-48e4-9b6d-86b3f43c2f2a");
    private static final Instant NOW = Instant.parse("2026-12-19T06:00:00Z");

    @Test
    void transientFailuresUseIncreasingButCappedDeterministicDelay() {
        var first = policy.decide(RUN, 0, new IOException("provider timeout"), NOW);
        var second = policy.decide(RUN, 1, new IOException("provider timeout"), NOW);
        var capped = policy.decide(RUN, 8, new IOException("provider timeout"), NOW);
        var terminal = policy.decide(RUN, 9, new IOException("provider timeout"), NOW);

        assertThat(first.terminal()).isFalse();
        assertThat(second.terminal()).isFalse();
        assertThat(second.retryAt()).isAfter(first.retryAt());
        assertThat(capped.terminal()).isFalse();
        assertThat(java.time.Duration.between(NOW, capped.retryAt())).isEqualTo(ReconciliationRetryPolicy.MAX_DELAY);
        assertThat(terminal.terminal()).isTrue();
        assertThat(first.failureCode()).isEqualTo("IO_EXCEPTION");
        assertThat(policy.decide(RUN, 0, new IOException("another message"), NOW).retryAt())
                .isEqualTo(first.retryAt());
    }

    @Test
    void invalidInputAndPermanentSqlErrorsDoNotRetry() {
        assertThat(policy.decide(RUN, 0, new IllegalArgumentException("invalid"), NOW).terminal()).isTrue();
        assertThat(policy.decide(RUN, 0, new SQLException("constraint", "23505"), NOW).terminal()).isTrue();
        assertThat(policy.decide(RUN, 0, new SQLException("connection", "08006"), NOW).terminal()).isFalse();
    }
}
