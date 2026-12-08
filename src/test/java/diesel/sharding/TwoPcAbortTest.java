package diesel.sharding;

import diesel.tx.CoordinatorLog;
import diesel.tx.CoordinatorState;
import diesel.tx.DistributedTransactionException;
import diesel.tx.TransactionParticipant;
import diesel.tx.TwoPhaseCommitCoordinator;
import diesel.tx.Work;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("network")
@Isolated
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class TwoPcAbortTest {
    @TempDir
    static Path tempDir;

    private static ShardCluster cluster;
    private static final Map<String, TransactionParticipant> PARTICIPANTS = new HashMap<>();

    @BeforeAll
    static void setUp() throws Exception {
        cluster = ShardCluster.start(tempDir, 3);
        for (int node = 0; node < 3; node++) {
            String table = "PA_" + node;
            cluster.queryNode(node, "CREATE TABLE " + table + " (id LONG PRIMARY KEY, v INTEGER)");
            PARTICIPANTS.put("node-" + (node + 1),
                    new ShardParticipant(cluster.coordinator().getShardManager(),
                            new ShardPlacement(node, "node-" + (node + 1), "localhost", cluster.port(node), table)));
        }
    }

    @AfterAll
    static void tearDown() {
        if (cluster != null) {
            cluster.close();
        }
    }

    @BeforeEach
    void clearRows() {
        for (int node = 0; node < 3; node++) {
            cluster.queryNode(node, "DELETE FROM PA_" + node);
        }
    }

    @Test
    void oneNoVoteAbortsEveryParticipant() {
        TransactionParticipant noVoter = new TransactionParticipant() {
            private final TransactionParticipant delegate = PARTICIPANTS.get("node-3");

            @Override
            public String id() {
                return delegate.id();
            }

            @Override
            public Object execute(String sql) {
                if (sql.startsWith("PREPARE TRANSACTION")) {
                    throw new IllegalStateException("participant refused to prepare");
                }
                return delegate.execute(sql);
            }
        };
        Map<String, TransactionParticipant> resolved = new HashMap<>(PARTICIPANTS);
        resolved.put("node-3", noVoter);
        TwoPhaseCommitCoordinator coordinator = new TwoPhaseCommitCoordinator(
                new CoordinatorLog(tempDir.resolve("pc-abort.log")), resolved::get);

        String gid = TwoPhaseCommitCoordinator.newGid();
        DistributedTransactionException error = assertThrows(DistributedTransactionException.class,
                () -> coordinator.execute(gid, List.of(
                        new Work(participant("node-1"), "INSERT INTO PA_0 (id, v) VALUES (1, 10)"),
                        new Work(participant("node-2"), "INSERT INTO PA_1 (id, v) VALUES (2, 20)"),
                        new Work(noVoter, "INSERT INTO PA_2 (id, v) VALUES (3, 30)"))));
        assertTrue(error.getMessage().contains("voted NO"), String.valueOf(error.getMessage()));
        assertEquals(CoordinatorState.ABORTED, coordinator.log().stateOf(gid));
        for (int node = 0; node < 3; node++) {
            assertEquals(0L, cluster.countOnNode(node, "PA_" + node));
        }
    }

    private static TransactionParticipant participant(String id) {
        TransactionParticipant participant = PARTICIPANTS.get(id);
        if (participant == null) {
            throw new IllegalStateException("No participant " + id);
        }
        return participant;
    }
}
