package diesel;

import diesel.concurrency.DeadlockPreventionPolicy;
import diesel.concurrency.LockManager;
import diesel.concurrency.LockMode;
import diesel.concurrency.TransactionAbortedException;
import diesel.concurrency.WoundWaitPolicy;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("concurrency")
class WoundWaitTest {

    private static final long OLD = 1L;
    private static final long YOUNG = 2L;
    private static final String R1 = "table:R1";
    private static final String R2 = "table:R2";

    @Test
    @Timeout(20)
    void olderTransactionWoundsYoungerHolder() throws Exception {
        LockManager manager = new LockManager(new WoundWaitPolicy());
        assertTrue(manager.tryAcquire(R2, LockMode.X, YOUNG));

        ExecutorService pool = Executors.newSingleThreadExecutor();
        AtomicReference<Exception> oldError = new AtomicReference<>();
        try {
            Future<?> oldFuture = pool.submit(() -> {
                try {
                    manager.acquire(R2, LockMode.X, OLD);
                } catch (Exception e) {
                    oldError.set(e);
                } finally {
                    manager.release(OLD);
                }
            });

            awaitWounded(manager);
            oldFuture.get(5, TimeUnit.SECONDS);
            assertNull(oldError.get(), "Older transaction must win the conflict");

            TransactionAbortedException exception = assertThrows(TransactionAbortedException.class,
                    () -> manager.tryAcquire(R1, LockMode.X, YOUNG));
            assertEquals(YOUNG, exception.getAbortedTxid());
            assertEquals("WoundWaitPolicy", exception.getPolicy());
            assertEquals("WoundWaitPolicy", manager.getPreventionPolicy().name());
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    @Timeout(20)
    void woundedWaiterIsNotifiedAndAborts() throws Exception {
        LockManager manager = new LockManager(new WoundWaitPolicy());
        assertTrue(manager.tryAcquire(R1, LockMode.X, OLD));
        assertTrue(manager.tryAcquire(R2, LockMode.X, YOUNG));

        ExecutorService pool = Executors.newFixedThreadPool(2);
        AtomicReference<Exception> youngError = new AtomicReference<>();
        AtomicReference<Exception> oldError = new AtomicReference<>();
        CountDownLatch youngWaiting = new CountDownLatch(1);
        try {
            Future<?> youngFuture = pool.submit(() -> {
                try {
                    manager.acquire(R1, LockMode.X, YOUNG);
                } catch (Exception e) {
                    youngError.set(e);
                } finally {
                    youngWaiting.countDown();
                    manager.release(YOUNG);
                }
            });

            long deadline = System.currentTimeMillis() + 5000;
            while (manager.waiterCount(R1) == 0 && System.currentTimeMillis() < deadline) {
                Thread.sleep(10);
            }
            assertTrue(manager.waiterCount(R1) == 1, "Younger transaction should be waiting on R1");

            Future<?> oldFuture = pool.submit(() -> {
                try {
                    manager.acquire(R2, LockMode.X, OLD);
                } catch (Exception e) {
                    oldError.set(e);
                } finally {
                    manager.release(OLD);
                }
            });

            deadline = System.currentTimeMillis() + 5000;
            while (youngError.get() == null && System.currentTimeMillis() < deadline) {
                Thread.sleep(10);
            }
            TransactionAbortedException exception = assertInstanceOf(TransactionAbortedException.class,
                    youngError.get());
            assertEquals(YOUNG, exception.getAbortedTxid());
            assertTrue(youngWaiting.await(5, TimeUnit.SECONDS));
            oldFuture.get(5, TimeUnit.SECONDS);
            youngFuture.get(5, TimeUnit.SECONDS);
            assertNull(oldError.get(), "Older transaction must not be aborted");
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    @Timeout(5)
    void policyDecisionsFollowTransactionAge() {
        DeadlockPreventionPolicy policy = new WoundWaitPolicy();
        assertEquals(DeadlockPreventionPolicy.Decision.ABORT_HOLDER, policy.onConflict(1L, 2L));
        assertEquals(DeadlockPreventionPolicy.Decision.WAIT, policy.onConflict(2L, 1L));
        assertEquals("WoundWaitPolicy", policy.name());
    }

    private static void awaitWounded(LockManager manager) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 5000;
        while (!manager.isWounded(YOUNG) && System.currentTimeMillis() < deadline) {
            Thread.sleep(10);
        }
        assertTrue(manager.isWounded(YOUNG), "Younger holder should have been wounded");
    }
}
