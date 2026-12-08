package diesel.tx;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("network")
@Isolated
class AtomicityTest {
    @TempDir
    Path tempDir;

    @Test
    void allThreeCommitWhenEveryParticipantVotesYes() {
        List<Recording> participants = List.of(new Recording("node-1", false),
                new Recording("node-2", false), new Recording("node-3", false));
        TwoPhaseCommitCoordinator coordinator = coordinator("atomic-commit", participants);
        String gid = TwoPhaseCommitCoordinator.newGid();

        coordinator.execute(gid, works(participants));

        for (Recording participant : participants) {
            assertTrue(participant.began);
            assertTrue(participant.prepared);
            assertTrue(participant.committed);
            assertFalse(participant.rolledBack);
        }
        assertEquals(CoordinatorState.COMMITTED, coordinator.log().stateOf(gid));
        assertTrue(coordinator.log().incomplete().isEmpty());
    }

    @Test
    void noParticipantCommitsWhenOneVotesNo() {
        List<Recording> participants = List.of(new Recording("node-1", false),
                new Recording("node-2", false), new Recording("node-3", true));
        TwoPhaseCommitCoordinator coordinator = coordinator("atomic-abort", participants);

        DistributedTransactionException error = assertThrows(DistributedTransactionException.class,
                () -> coordinator.execute("ATOMIC-ABORT", works(participants)));
        assertTrue(error.getMessage().contains("voted NO"), String.valueOf(error.getMessage()));
        for (Recording participant : participants) {
            assertFalse(participant.committed);
            assertTrue(participant.rolledBack);
        }
        assertEquals(CoordinatorState.ABORTED, coordinator.log().stateOf("ATOMIC-ABORT"));
    }

    private TwoPhaseCommitCoordinator coordinator(String name, List<Recording> participants) {
        return new TwoPhaseCommitCoordinator(new CoordinatorLog(tempDir.resolve(name + ".log")),
                id -> participants.stream().filter(p -> p.id.equals(id)).findFirst().orElse(null));
    }

    private static List<Work> works(List<Recording> participants) {
        return participants.stream().map(p -> new Work(p, "INSERT INTO t VALUES (1)")).toList();
    }

    private static final class Recording implements TransactionParticipant {
        private final String id;
        private final boolean failPrepare;
        private boolean began;
        private boolean prepared;
        private boolean committed;
        private boolean rolledBack;

        private Recording(String id, boolean failPrepare) {
            this.id = id;
            this.failPrepare = failPrepare;
        }

        @Override
        public String id() {
            return id;
        }

        @Override
        public Object execute(String sql) {
            if (sql.equals("BEGIN TRANSACTION")) {
                began = true;
            } else if (sql.startsWith("PREPARE TRANSACTION")) {
                if (failPrepare) {
                    throw new IllegalStateException("NO vote");
                }
                prepared = true;
            } else if (sql.startsWith("COMMIT PREPARED")) {
                committed = true;
            } else if (sql.startsWith("ROLLBACK PREPARED") || sql.equals("ROLLBACK")) {
                rolledBack = true;
            }
            return "OK";
        }
    }
}
