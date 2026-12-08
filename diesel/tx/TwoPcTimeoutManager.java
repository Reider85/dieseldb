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
    public static final String PREPARE_TIMEOUT = ConfigLoader.TWO_PC_PREPARE_TIMEOUT;
    public static final String COMMIT_TIMEOUT = ConfigLoader.TWO_PC_COMMIT_TIMEOUT;
    public static final String MAX_RETRIES = ConfigLoader.TWO_PC_MAX_RETRIES;
    public static final String HEURISTIC_AFTER = ConfigLoader.TWO_PC_HEURISTIC_AFTER;
    public static final String RETRY_BACKOFF_BASE = ConfigLoader.TWO_PC_RETRY_BACKOFF_BASE;
    public static final String RETRY_MAX_BACKOFF = ConfigLoader.TWO_PC_RETRY_MAX_BACKOFF;

    public static long prepareTimeoutMs() {
        return ConfigLoader.get2pcLong(PREPARE_TIMEOUT, ConfigLoader.DEFAULT_TWO_PC_TIMEOUT_MS);
    }

    public static long commitTimeoutMs() {
        return ConfigLoader.get2pcLong(COMMIT_TIMEOUT, ConfigLoader.DEFAULT_TWO_PC_TIMEOUT_MS);
    }

    public static int maxRetries() {
        return (int) ConfigLoader.get2pcLong(MAX_RETRIES, ConfigLoader.DEFAULT_TWO_PC_MAX_RETRIES);
    }

    public static long heuristicAfterMs() {
        return ConfigLoader.get2pcLong(HEURISTIC_AFTER, ConfigLoader.DEFAULT_TWO_PC_HEURISTIC_AFTER_MS);
    }

    public static long retryBackoffBaseMs() {
        return ConfigLoader.get2pcLong(RETRY_BACKOFF_BASE, ConfigLoader.DEFAULT_TWO_PC_RETRY_BACKOFF_BASE_MS);
    }

    public static long retryMaxBackoffMs() {
        return ConfigLoader.get2pcLong(RETRY_MAX_BACKOFF, ConfigLoader.DEFAULT_TWO_PC_RETRY_MAX_BACKOFF_MS);
    }

    public static long backoffMs(int attempt) {
        long base = retryBackoffBaseMs();
        long max = retryMaxBackoffMs();
        if (base <= 0 || max <= 0) {
            return 0;
        }
        long delay = Math.min(base, max);
        for (int i = 0; i < attempt; i++) {
            if (delay >= max) {
                return max;
            }
            delay = Math.min(delay > max / 2 ? max : delay * 2, max);
        }
        return delay;
    }

    public static <T> T withRetry(Supplier<T> call, long timeoutMs, String gid) {
        int retries = Math.max(0, maxRetries());
        RuntimeException last = null;
        for (int attempt = 0; attempt <= retries; attempt++) {
            try {
                return withTimeout(call, timeoutMs, gid);
            } catch (RuntimeException e) {
                last = e;
                if (attempt < retries) {
                    long delay = backoffMs(attempt);
                    if (delay > 0) {
                        try {
                            Thread.sleep(delay);
                        } catch (InterruptedException interrupted) {
                            Thread.currentThread().interrupt();
                            throw new DistributedTransactionException("2PC retry interrupted for " + gid, interrupted);
                        }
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

    private TwoPcTimeoutManager() {
    }
}
