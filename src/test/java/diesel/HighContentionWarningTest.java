package diesel;

import ch.qos.logback.classic.Level;
import diesel.concurrency.LockManager;
import diesel.concurrency.LockMode;
import diesel.concurrency.NoWaitPolicy;
import diesel.concurrency.TransactionAbortedException;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("concurrency")
class HighContentionWarningTest {

    private static final int CONFLICTING = 51;
    private static final int FREE = 49;

    @Test
    @Timeout(60)
    void highContentionAbortsMoreThanHalfAndLogsWarning() throws Exception {
        NoWaitPolicy policy = new NoWaitPolicy();
        LockManager manager = new LockManager(policy);
        for (int i = 0; i < CONFLICTING; i++) {
            assertTrue(manager.tryAcquire("row:R" + i, LockMode.X, 1000L + i));
        }

        int aborts = 0;
        int successes = 0;
        try (Slf4jLogCapture capture = new Slf4jLogCapture(NoWaitPolicy.class, Level.WARN)) {
            for (int i = 0; i < CONFLICTING; i++) {
                try {
                    manager.acquire("row:R" + i, LockMode.X, 2000L + i);
                } catch (TransactionAbortedException e) {
                    aborts++;
                }
            }
            for (int i = 0; i < FREE; i++) {
                manager.acquire("row:F" + i, LockMode.X, 3000L + i);
                successes++;
            }

            assertEquals(1, capture.eventsMatching(Level.WARN, "high contention").size(),
                    "Exactly one warning should be emitted for a high-contention burst");
        }

        double abortRate = (double) aborts / (aborts + successes);
        assertTrue(abortRate > 0.5, "Expected abort rate > 50%, got " + abortRate);
        assertEquals(CONFLICTING, policy.conflicts());
        assertEquals(CONFLICTING, policy.aborts());
        assertTrue(policy.abortRatio() > 0.5);
        assertTrue(policy.hasWarned());
    }

    @Test
    void sparseConflictsDoNotEmitWarning() throws Exception {
        NoWaitPolicy policy = new NoWaitPolicy();
        LockManager manager = new LockManager(policy);
        assertTrue(manager.tryAcquire("row:single", LockMode.X, 1L));

        try (Slf4jLogCapture capture = new Slf4jLogCapture(NoWaitPolicy.class, Level.WARN)) {
            assertThrowsAbort(manager, 2L);
            assertTrue(capture.eventsMatching(Level.WARN, "high contention").isEmpty());
        }

        assertEquals(1, policy.conflicts());
        assertFalse(policy.hasWarned());

        policy.reset();
        assertEquals(0, policy.conflicts());
        assertEquals(0.0, policy.abortRatio());
        assertFalse(policy.hasWarned());
    }

    private static void assertThrowsAbort(LockManager manager, long txid) throws Exception {
        try {
            manager.acquire("row:single", LockMode.X, txid);
            org.junit.jupiter.api.Assertions.fail("Expected an immediate abort");
        } catch (TransactionAbortedException expected) {
            assertEquals("NoWaitPolicy", expected.getPolicy());
        }
    }
}
