package diesel.tx;

import diesel.ConfigLoader;
import diesel.TestWaits;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("network")
@Isolated
class TwoPcTimeoutTest {
    @TempDir
    Path tempDir;

    @AfterEach
    void clearProperties() {
        for (String key : List.of(TwoPcTimeoutManager.PREPARE_TIMEOUT, TwoPcTimeoutManager.COMMIT_TIMEOUT,
                TwoPcTimeoutManager.MAX_RETRIES, TwoPcTimeoutManager.HEURISTIC_AFTER,
                TwoPcTimeoutManager.RETRY_BACKOFF_BASE, TwoPcTimeoutManager.RETRY_MAX_BACKOFF)) {
            System.clearProperty(key);
        }
    }

    @Test
    void timeoutTest() {
        System.setProperty(TwoPcTimeoutManager.PREPARE_TIMEOUT, "20");
        assertThrows(DistributedTransactionException.class, () -> TwoPcTimeoutManager.withTimeout(() -> {
            sleep(200);
            return "late";
        }, TwoPcTimeoutManager.prepareTimeoutMs(), "GID"));
    }

    @Test
    void prepareTimeoutAbortsTransaction() {
        System.setProperty(TwoPcTimeoutManager.PREPARE_TIMEOUT, "5");
        System.setProperty(TwoPcTimeoutManager.COMMIT_TIMEOUT, "100");
        System.setProperty(TwoPcTimeoutManager.MAX_RETRIES, "0");
        TransactionParticipant participant = new TransactionParticipant() {
            @Override
            public String id() {
                return "node-1";
            }

            @Override
            public Object execute(String sql) {
                return "OK";
            }

            @Override
            public ParticipantVote vote(String sql) {
                sleep(60);
                return ParticipantVote.yes();
            }
        };
        CoordinatorLog log = new CoordinatorLog(tempDir.resolve("prepare-timeout.log"));
        TwoPhaseCommitCoordinator coordinator = new TwoPhaseCommitCoordinator(log, id -> participant);
        String gid = TwoPhaseCommitCoordinator.newGid();
        assertThrows(DistributedTransactionException.class, () -> coordinator.execute(gid,
                List.of(new Work(participant, "INSERT INTO t VALUES (1)"))));
        assertEquals(CoordinatorState.ABORTED, log.stateOf(gid));
        assertTrue(log.incomplete().isEmpty());
        log.close();
    }

    @Test
    void retryTest() {
        System.setProperty(TwoPcTimeoutManager.MAX_RETRIES, "3");
        System.setProperty(TwoPcTimeoutManager.RETRY_BACKOFF_BASE, "1");
        AtomicInteger attempts = new AtomicInteger();
        String result = TwoPcTimeoutManager.withRetry(() -> {
            if (attempts.incrementAndGet() < 4) {
                throw new IllegalStateException("transient");
            }
            return "ok";
        }, 1000, "GID");
        assertEquals("ok", result);
        assertEquals(4, attempts.get());
        assertEquals(1, TwoPcTimeoutManager.backoffMs(0));
        assertEquals(2, TwoPcTimeoutManager.backoffMs(1));
        assertEquals(4, TwoPcTimeoutManager.backoffMs(2));
        System.setProperty(TwoPcTimeoutManager.RETRY_MAX_BACKOFF, "3");
        assertEquals(3, TwoPcTimeoutManager.backoffMs(2));
    }

    @Test
    void retryBeforeAbortTest() {
        System.setProperty(TwoPcTimeoutManager.MAX_RETRIES, "3");
        System.setProperty(TwoPcTimeoutManager.PREPARE_TIMEOUT, "100");
        System.setProperty(TwoPcTimeoutManager.COMMIT_TIMEOUT, "100");
        System.setProperty(TwoPcTimeoutManager.RETRY_BACKOFF_BASE, "1");
        System.setProperty(TwoPcTimeoutManager.RETRY_MAX_BACKOFF, "1");
        AtomicInteger attempts = new AtomicInteger();
        TransactionParticipant failing = new TransactionParticipant() {
            @Override
            public String id() {
                return "node-1";
            }

            @Override
            public Object execute(String sql) {
                attempts.incrementAndGet();
                throw new IllegalStateException("participant unreachable");
            }
        };
        CoordinatorLog log = new CoordinatorLog(tempDir.resolve("retry-abort.log"));
        TwoPhaseCommitCoordinator coordinator = new TwoPhaseCommitCoordinator(log, id -> failing);
        String gid = TwoPhaseCommitCoordinator.newGid();
        assertThrows(DistributedTransactionException.class, () -> coordinator.execute(gid,
                List.of(new Work(failing, "INSERT INTO t VALUES (1)"))));
        assertEquals(4, attempts.get());
        assertEquals(CoordinatorState.ABORTED, log.stateOf(gid));
        log.close();
    }

    @Test
    void heuristicExceptionTest() {
        System.setProperty(TwoPcTimeoutManager.MAX_RETRIES, "0");
        System.setProperty(TwoPcTimeoutManager.COMMIT_TIMEOUT, "100");
        System.setProperty(TwoPcTimeoutManager.HEURISTIC_AFTER, "20");
        AtomicBoolean failCommit = new AtomicBoolean(true);
        TransactionParticipant participant = new TransactionParticipant() {
            @Override
            public String id() {
                return "node-1";
            }

            @Override
            public Object execute(String sql) {
                if (sql.startsWith("COMMIT PREPARED") && failCommit.get()) {
                    throw new IllegalStateException("participant unreachable");
                }
                return "OK";
            }
        };
        CoordinatorLog log = new CoordinatorLog(tempDir.resolve("heuristic.log"));
        TwoPhaseCommitCoordinator coordinator = new TwoPhaseCommitCoordinator(log, id -> participant);
        String gid = TwoPhaseCommitCoordinator.newGid();
        HeuristicException error = assertThrows(HeuristicException.class, () -> coordinator.execute(gid,
                List.of(new Work(participant, "INSERT INTO t VALUES (1)"))));
        assertEquals(HeuristicDecision.NONE, error.decision());
        assertEquals(CoordinatorState.HEURISTIC, log.stateOf(gid));
        assertNotNull(log.heuristicAt(gid));
        sleep(40);
        HeuristicException escalated = assertThrows(HeuristicException.class, coordinator::recover);
        assertEquals(gid, escalated.gid());
        failCommit.set(false);
        coordinator.resolveHeuristically(gid, HeuristicDecision.COMMIT);
        assertEquals(HeuristicDecision.COMMIT, log.decisionOf(gid));
        assertDoesNotThrow(coordinator::recover);
        log.close();
    }

    @Test
    void configDefaultsTest() {
        assertEquals(30000, ConfigLoader.get2pcLong(TwoPcTimeoutManager.PREPARE_TIMEOUT, 0));
        assertEquals(30000, ConfigLoader.get2pcLong(TwoPcTimeoutManager.COMMIT_TIMEOUT, 0));
        assertEquals(3, ConfigLoader.get2pcLong(TwoPcTimeoutManager.MAX_RETRIES, 0));
        assertEquals(10, ConfigLoader.get2pcLong(TwoPcTimeoutManager.RETRY_BACKOFF_BASE, 0));
        assertEquals(1000, ConfigLoader.get2pcLong(TwoPcTimeoutManager.RETRY_MAX_BACKOFF, 0));
        assertEquals(3600000, ConfigLoader.get2pcLong(TwoPcTimeoutManager.HEURISTIC_AFTER, 0));
    }

    private static void sleep(long ms) {
        try {
            TestWaits.sleepForTiming(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
