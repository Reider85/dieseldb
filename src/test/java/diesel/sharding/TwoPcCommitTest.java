package diesel.sharding;

import diesel.tx.CoordinatorLog;
import diesel.tx.CoordinatorState;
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
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("network")
@Isolated
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class TwoPcCommitTest {
    @TempDir
    static Path tempDir;

    private static ShardCluster cluster;
    private static final Map<String, TransactionParticipant> PARTICIPANTS = new HashMap<>();

    @BeforeAll
    static void setUp() throws Exception {
        cluster = ShardCluster.start(tempDir, 3);
        for (int node = 0; node < 3; node++) {
            String table = "PC_" + node;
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
            cluster.queryNode(node, "DELETE FROM PC_" + node);
        }
    }

    @Test
    void allThreeShardsCommitAndBecomeVisible() {
        TwoPhaseCommitCoordinator coordinator = coordinator("pc-commit");
        String gid = TwoPhaseCommitCoordinator.newGid();
        Object status = coordinator.execute(gid, List.of(
                new Work(participant("node-1"), "INSERT INTO PC_0 (id, v) VALUES (1, 10)"),
                new Work(participant("node-2"), "INSERT INTO PC_1 (id, v) VALUES (2, 20)"),
                new Work(participant("node-3"), "INSERT INTO PC_2 (id, v) VALUES (3, 30)")));
        assertTrue(status.toString().contains("committed"), String.valueOf(status));
        assertEquals(CoordinatorState.COMMITTED, coordinator.log().stateOf(gid));
        for (int node = 0; node < 3; node++) {
            assertEquals(1L, cluster.countOnNode(node, "PC_" + node));
        }
    }

    private static TwoPhaseCommitCoordinator coordinator(String name) {
        return new TwoPhaseCommitCoordinator(new CoordinatorLog(tempDir.resolve(name + ".log")),
                PARTICIPANTS::get);
    }

    private static TransactionParticipant participant(String id) {
        TransactionParticipant participant = PARTICIPANTS.get(id);
        if (participant == null) {
            throw new IllegalStateException("No participant " + id);
        }
        return participant;
    }
}
