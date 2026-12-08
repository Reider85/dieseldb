package diesel.tx;

import diesel.ConfigLoader;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;

/**
 * Phase timeouts and retry policy for two-phase commit (prompt4 #118).
 */
public final class TwoPcTimeoutManager {
    public static final String PREPARE_TIMEOUT = "2pc.prepare.timeout.ms";
    public static final String COMMIT_TIMEOUT = "2pc.commit.timeout.ms";
    public static final String MAX_RETRIES = "2pc.max.retries";
    public static final String HEURISTIC_AFTER = "2pc.heuristic.after.ms";

    private static final long DEFAULT_TIMEOUT = 30_000L;
    private static final long DEFAULT_HEURISTIC_AFTER = 3_600_000L;

    public static long prepareTimeoutMs() {
        return property(PREPARE_TIMEOUT, ConfigLoader.getInt(PREPARE_TIMEOUT, (int) DEFAULT_TIMEOUT));
    }

    public static long commitTimeoutMs() {
        return property(COMMIT_TIMEOUT, ConfigLoader.getInt(COMMIT_TIMEOUT, (int) DEFAULT_TIMEOUT));
    }

    public static int maxRetries() {
        return (int) property(MAX_RETRIES, ConfigLoader.getInt(MAX_RETRIES, 3));
    }

    public static long heuristicAfterMs() {
        return property(HEURISTIC_AFTER, DEFAULT_HEURISTIC_AFTER);
    }

    public static <T> T withRetry(Supplier<T> call, long timeoutMs, String gid) {
        int attempts = Math.max(1, maxRetries());
        RuntimeException last = null;
        for (int attempt = 0; attempt < attempts; attempt++) {
            try {
                return withTimeout(call, timeoutMs, gid);
            } catch (RuntimeException e) {
                last = e;
                if (attempt + 1 < attempts) {
                    try {
                        Thread.sleep(10L << attempt);
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        throw new DistributedTransactionException("2PC retry interrupted for " + gid, interrupted);
                    }
                }
            }
        }
        throw last;
    }

    public static <T> T withTimeout(Supplier<T> call, long timeoutMs, String gid) {
        CompletableFuture<T> future = CompletableFuture.supplyAsync(call);
        try {
            return future.get(timeoutMs, TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            future.cancel(true);
            throw new DistributedTransactionException("2PC participant timed out after " + timeoutMs
                    + " ms for " + gid, e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new DistributedTransactionException("2PC participant interrupted for " + gid, e);
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof RuntimeException runtime) {
                throw runtime;
            }
            throw new DistributedTransactionException("2PC participant failed for " + gid, cause);
        }
    }

    private static long property(String key, long fallback) {
        String raw = System.getProperty(key);
        if (raw == null || raw.isBlank()) {
            return fallback;
        }
        try {
            return Long.parseLong(raw.trim());
        } catch (NumberFormatException e) {
            return fallback;
        }
    }

    private TwoPcTimeoutManager() {
    }
}
