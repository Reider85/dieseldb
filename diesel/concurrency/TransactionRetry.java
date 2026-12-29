package diesel.concurrency;

import java.util.Objects;
import java.util.function.Supplier;

/**
 * Bounded client-side retry for transactions aborted by a deadlock prevention
 * policy (no-wait, wait-die, wound-wait). Each attempt must be a complete
 * transaction that releases its locks on failure; this helper only re-invokes
 * it with a short exponential backoff.
 */
public final class TransactionRetry {

    public static final int DEFAULT_MAX_ATTEMPTS = 3;
    public static final long DEFAULT_BACKOFF_BASE_MS = 5L;
    public static final long MAX_BACKOFF_MS = 100L;

    private TransactionRetry() {
    }

    /** Retries with {@link #DEFAULT_MAX_ATTEMPTS} attempts and {@link #DEFAULT_BACKOFF_BASE_MS} base backoff. */
    public static <T> T withRetry(Supplier<T> attempt) {
        return withRetry(attempt, DEFAULT_MAX_ATTEMPTS, DEFAULT_BACKOFF_BASE_MS);
    }

    /**
     * Runs {@code attempt} until it succeeds or {@code maxAttempts} aborts have
     * been observed. The last {@link TransactionAbortedException} is rethrown.
     */
    public static <T> T withRetry(Supplier<T> attempt, int maxAttempts, long backoffBaseMs) {
        if (attempt == null) {
            throw new IllegalArgumentException("attempt cannot be null");
        }
        if (maxAttempts < 1) {
            throw new IllegalArgumentException("maxAttempts must be >= 1");
        }
        TransactionAbortedException lastAbort = null;
        for (int attemptNumber = 1; attemptNumber <= maxAttempts; attemptNumber++) {
            try {
                return attempt.get();
            } catch (TransactionAbortedException e) {
                lastAbort = e;
                if (attemptNumber == maxAttempts) {
                    break;
                }
                long shift = Math.min(attemptNumber - 1, 20);
                long delay = Math.min(MAX_BACKOFF_MS, backoffBaseMs * (1L << shift));
                if (delay > 0) {
                    try {
                        Thread.sleep(delay);
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        throw e;
                    }
                }
            }
        }
        throw Objects.requireNonNull(lastAbort, "Retry loop exited without an aborted attempt");
    }
}
