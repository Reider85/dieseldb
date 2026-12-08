package diesel.tx;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

@Tag("network")
@Isolated
class TwoPcTimeoutTest {
    @Test
    void timeoutTest() {
        System.setProperty(TwoPcTimeoutManager.PREPARE_TIMEOUT, "20");
        try {
            assertThrows(DistributedTransactionException.class, () -> TwoPcTimeoutManager.withTimeout(() -> {
                try {
                    Thread.sleep(200);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                return "late";
            }, TwoPcTimeoutManager.prepareTimeoutMs(), "GID"));
        } finally {
            System.clearProperty(TwoPcTimeoutManager.PREPARE_TIMEOUT);
        }
    }

    @Test
    void retryTest() {
        System.setProperty(TwoPcTimeoutManager.MAX_RETRIES, "3");
        try {
            AtomicInteger attempts = new AtomicInteger();
            String result = TwoPcTimeoutManager.withRetry(() -> {
                if (attempts.incrementAndGet() < 3) {
                    throw new IllegalStateException("transient");
                }
                return "ok";
            }, 1000, "GID");
            assertEquals("ok", result);
            assertEquals(3, attempts.get());
        } finally {
            System.clearProperty(TwoPcTimeoutManager.MAX_RETRIES);
        }
    }

    @Test
    void heuristicExceptionTest() {
        TransactionParticipant failing = new TransactionParticipant() {
            @Override
            public String id() {
                return "node-1";
            }

            @Override
            public Object execute(String sql) {
                if (sql.startsWith("COMMIT PREPARED")) {
                    throw new IllegalStateException("participant unreachable");
                }
                return "OK";
            }
        };
        TwoPhaseCommitCoordinator coordinator = new TwoPhaseCommitCoordinator(
                new CoordinatorLog(Path.of("target", "2pc-heuristic-test.log")), id -> failing);
        HeuristicException error = assertThrows(HeuristicException.class, () -> coordinator.execute(
                TwoPhaseCommitCoordinator.newGid(), List.of(new Work(failing, "INSERT INTO t VALUES (1)"))));
        assertEquals(HeuristicDecision.NONE, error.decision());
    }
}
