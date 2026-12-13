package diesel;

import diesel.concurrency.DeadlockPreventionPolicy;
import diesel.concurrency.LockManager;
import diesel.concurrency.LockMode;
import diesel.concurrency.TransactionAbortedException;
import diesel.concurrency.WaitDiePolicy;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("concurrency")
class WaitDieTest {

    private static final long OLD = 1L;
    private static final long YOUNG = 2L;
    private static final String R1 = "table:R1";
    private static final String R2 = "table:R2";

    @Test
    @Timeout(20)
    void olderTransactionWaitsAndYoungerDies() throws Exception {
        LockManager manager = new LockManager(new WaitDiePolicy());
        assertTrue(manager.tryAcquire(R1, LockMode.X, OLD));
        assertTrue(manager.tryAcquire(R2, LockMode.X, YOUNG));

        ExecutorService pool = Executors.newFixedThreadPool(2);
        AtomicReference<Exception> oldError = new AtomicReference<>();
        AtomicReference<Exception> youngError = new AtomicReference<>();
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
            Future<?> youngFuture = pool.submit(() -> {
                try {
                    manager.acquire(R1, LockMode.X, YOUNG);
                } catch (Exception e) {
                    youngError.set(e);
                } finally {
                    manager.release(YOUNG);
                }
            });

            Exception aborted = awaitException(youngError);
            TransactionAbortedException exception = assertInstanceOf(TransactionAbortedException.class, aborted);
            assertEquals(YOUNG, exception.getAbortedTxid());
            assertEquals("WaitDiePolicy", exception.getPolicy());
            assertTrue(exception.getMessage().contains("WaitDiePolicy"));

            oldFuture.get(5, TimeUnit.SECONDS);
            youngFuture.get(5, TimeUnit.SECONDS);
            assertNull(oldError.get(), "Older transaction must wait, not abort");
            assertTrue(manager.heldModes(R2).isEmpty(), "Younger released its lock on abort");
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    @Timeout(5)
    void policyDecisionsFollowTransactionAge() {
        DeadlockPreventionPolicy policy = new WaitDiePolicy();
        assertEquals(DeadlockPreventionPolicy.Decision.WAIT, policy.onConflict(1L, 2L));
        assertEquals(DeadlockPreventionPolicy.Decision.ABORT_REQUESTER, policy.onConflict(2L, 1L));
        assertEquals("WaitDiePolicy", policy.name());
    }

    private static Exception awaitException(AtomicReference<Exception> ref) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 5000;
        while (ref.get() == null && System.currentTimeMillis() < deadline) {
            Thread.sleep(10);
        }
        Exception exception = ref.get();
        assertTrue(exception != null, "Expected the younger transaction to abort within 5000 ms");
        return exception;
    }
}
