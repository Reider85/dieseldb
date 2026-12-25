package diesel;

import diesel.concurrency.LockManager;
import diesel.concurrency.LockMode;
import diesel.concurrency.NoWaitPolicy;
import diesel.concurrency.TransactionAbortedException;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.parallel.Isolated;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

@Tag("concurrency")
@Isolated
class LowContentionBenchmark {

    private static final String HOT = "table:hot";
    private static final int FREE_TRANSACTIONS = 99;
    private static final int SAMPLES = 3;

    @Test
    @Timeout(60)
    void noWaitAvoidsBlockingOnOnePercentConflicts() throws Exception {
        verifyFreeWorkload(new LockManager());
        verifyFreeWorkload(new LockManager(new NoWaitPolicy()));

        long detectionBest = Long.MAX_VALUE;
        long noWaitBest = Long.MAX_VALUE;
        for (int sample = 0; sample < SAMPLES; sample++) {
            detectionBest = Math.min(detectionBest, measureDetectionAttempt(new LockManager()));
            noWaitBest = Math.min(noWaitBest, measureNoWaitAttempt(new LockManager(new NoWaitPolicy())));
        }

        assertTrue(noWaitBest * 2 < detectionBest,
                "No-wait conflict attempt (" + noWaitBest + " ns) must beat detection-based ("
                        + detectionBest + " ns) on a 1% conflict workload");
    }

    private static void verifyFreeWorkload(LockManager manager) throws Exception {
        for (int i = 0; i < FREE_TRANSACTIONS; i++) {
            long txid = 100L + i;
            manager.acquire("row:free" + i, LockMode.X, txid);
            manager.release(txid);
        }
    }

    private static long measureDetectionAttempt(LockManager manager) throws Exception {
        assertTrue(manager.tryAcquire(HOT, LockMode.X, 1L));
        ExecutorService pool = Executors.newSingleThreadExecutor();
        AtomicReference<Exception> error = new AtomicReference<>();
        AtomicBoolean sawWaiter = new AtomicBoolean();
        long start = System.nanoTime();
        try {
            Future<?> requester = pool.submit(() -> {
                try {
                    manager.acquire(HOT, LockMode.X, 2L);
                } catch (Exception e) {
                    error.set(e);
                }
            });

            long deadline = System.currentTimeMillis() + 3000;
            while (!requester.isDone() && System.currentTimeMillis() < deadline) {
                if (manager.waiterCount(HOT) > 0) {
                    sawWaiter.set(true);
                }
                TestWaits.sleepForTiming(1);
            }
            assertTrue(sawWaiter.get(), "Detection-based mode must actually block the conflicting requester");
            // Keep the lock held briefly to measure the blocking duration.
            TestWaits.sleepForTiming(25);
            manager.release(1L);
            requester.get(5, TimeUnit.SECONDS);
            assertNull(error.get());
            long elapsed = System.nanoTime() - start;
            assertEquals(0, manager.waiterCount(HOT));
            return elapsed;
        } finally {
            pool.shutdownNow();
        }
    }

    private static long measureNoWaitAttempt(LockManager manager) throws InterruptedException {
        assertTrue(manager.tryAcquire(HOT, LockMode.X, 1L));
        long start = System.nanoTime();
        try {
            manager.acquire(HOT, LockMode.X, 2L);
            fail("The conflicting requester must abort immediately");
        } catch (TransactionAbortedException expected) {
            assertEquals("NoWaitPolicy", expected.getPolicy());
        }
        long elapsed = System.nanoTime() - start;
        assertEquals(0, manager.waiterCount(HOT), "No-wait must never register a waiter");
        assertTrue(manager.getWaitForEdges().isEmpty());
        manager.release(1L);
        return elapsed;
    }
}
