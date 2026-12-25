package diesel;

import diesel.concurrency.DeadlockPreventionPolicy;
import diesel.concurrency.LockManager;
import diesel.concurrency.LockMode;
import diesel.concurrency.NoWaitPolicy;
import diesel.concurrency.TransactionAbortedException;
import diesel.concurrency.TransactionRetry;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("concurrency")
class NoWaitTest {

    private static final String HOT = "table:hot";

    @Test
    @Timeout(20)
    void firstConflictAbortsRequesterImmediately() throws Exception {
        LockManager manager = new LockManager(new NoWaitPolicy());
        assertTrue(manager.tryAcquire(HOT, LockMode.X, 1L));

        long start = System.nanoTime();
        TransactionAbortedException aborted = assertThrows(TransactionAbortedException.class,
                () -> manager.acquire(HOT, LockMode.X, 2L));
        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);

        assertEquals(2L, aborted.getAbortedTxid());
        assertEquals("NoWaitPolicy", aborted.getPolicy());
        assertTrue(aborted.getMessage().contains("Retry recommended"));
        assertTrue(elapsedMs < 2000, "No-wait must abort immediately, took " + elapsedMs + " ms");
        assertTrue(manager.getWaitForEdges().isEmpty(), "No-wait must never register a waiter");
        assertEquals(0, manager.waiterCount(HOT));
        assertFalse(manager.isWounded(2L), "Immediate abort is not a wound");
        assertTrue(manager.heldModes(HOT).contains(LockMode.X), "Holder keeps its lock");
    }

    @Test
    void policyAlwaysAbortsRequester() {
        NoWaitPolicy policy = new NoWaitPolicy();
        assertEquals(DeadlockPreventionPolicy.Decision.ABORT_REQUESTER, policy.onConflict(1L, 2L));
        assertEquals(DeadlockPreventionPolicy.Decision.ABORT_REQUESTER, policy.onConflict(2L, 1L));
        assertEquals("NoWaitPolicy", policy.name());
        assertEquals(2, policy.conflicts());
        assertEquals(2, policy.aborts());
        assertTrue(policy.abortRatio() > 0.5);
    }

    @Test
    @Timeout(20)
    void clientRetrySucceedsAfterHolderReleases() throws Exception {
        LockManager manager = new LockManager(new NoWaitPolicy());
        assertTrue(manager.tryAcquire(HOT, LockMode.X, 1L));

        ExecutorService pool = Executors.newSingleThreadExecutor();
        AtomicInteger attempts = new AtomicInteger();
        try {
            pool.submit(() -> {
                // Hold the lock long enough for the retry loop to observe contention.
                TestWaits.sleepForTiming(60);
                manager.release(1L);
                return null;
            });

            Boolean acquired = TransactionRetry.withRetry(() -> {
                attempts.incrementAndGet();
                try {
                    manager.acquire(HOT, LockMode.X, 2L);
                    return true;
                } catch (InterruptedException e) {
                    throw new IllegalStateException(e);
                }
            }, 10, 5L);

            assertTrue(acquired);
            assertTrue(attempts.get() >= 2, "First attempt must abort while the holder owns the lock");
            assertEquals(0, manager.waiterCount(HOT));
        } finally {
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void retryRethrowsLastAbortWhenAttemptsAreExhausted() {
        LockManager manager = new LockManager(new NoWaitPolicy());
        assertTrue(manager.tryAcquire(HOT, LockMode.X, 1L));

        AtomicInteger attempts = new AtomicInteger();
        TransactionAbortedException finalAbort = assertThrows(TransactionAbortedException.class,
                () -> TransactionRetry.withRetry(() -> {
                    attempts.incrementAndGet();
                    try {
                        manager.acquire(HOT, LockMode.X, 2L);
                        return true;
                    } catch (InterruptedException e) {
                        throw new IllegalStateException(e);
                    }
                }, 3, 1L));

        assertEquals(3, attempts.get());
        assertEquals(2L, finalAbort.getAbortedTxid());
        assertEquals("NoWaitPolicy", finalAbort.getPolicy());
    }
}
