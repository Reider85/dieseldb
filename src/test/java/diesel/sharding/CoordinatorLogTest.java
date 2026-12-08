package diesel.sharding;

import diesel.DatabaseClient;
import diesel.tx.CoordinatorLog;
import diesel.tx.CoordinatorState;
import diesel.tx.HeuristicDecision;
import diesel.tx.TransactionParticipant;
import diesel.tx.TwoPhaseCommitCoordinator;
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

@Tag("network")
@Isolated
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class CoordinatorLogTest {
    @TempDir
    static Path tempDir;

    private static ShardCluster cluster;
    private static final Map<String, TransactionParticipant> PARTICIPANTS = new HashMap<>();

    @BeforeAll
    static void setUp() throws Exception {
        cluster = ShardCluster.start(tempDir, 2);
        for (int node = 0; node < 2; node++) {
            String table = "CL_" + node;
            cluster.queryNode(node, "CREATE TABLE " + table + " (id LONG PRIMARY KEY, v INTEGER)");
            PARTICIPANTS.put("node-" + (node + 1), new ShardParticipant(cluster.coordinator().getShardManager(),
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
        cluster.queryNode(0, "DELETE FROM CL_0");
        cluster.queryNode(1, "DELETE FROM CL_1");
    }

    @Test
    void logPersistTest() {
        Path path = tempDir.resolve("log-persist.log");
        CoordinatorLog log = new CoordinatorLog(path);
        log.begin("GID1", List.of("node-1", "node-2"));
        log.state("GID1", CoordinatorState.PREPARED);
        CoordinatorLog reopened = new CoordinatorLog(path);
        assertEquals(CoordinatorState.PREPARED, reopened.stateOf("GID1"));
        assertEquals(List.of("node-1", "node-2"), reopened.participants("GID1"));
        assertEquals(List.of("GID1"), reopened.incomplete());
    }

    @Test
    void coordinatorRecoveryTest() {
        String gid = TwoPhaseCommitCoordinator.newGid();
        prepare(0, gid, "INSERT INTO CL_0 (id, v) VALUES (1, 10)");
        prepare(1, gid, "INSERT INTO CL_1 (id, v) VALUES (2, 20)");
        Path path = tempDir.resolve("recovery.log");
        CoordinatorLog log = new CoordinatorLog(path);
        log.begin(gid, List.of("node-1", "node-2"));
        log.state(gid, CoordinatorState.PREPARED);
        log.state(gid, CoordinatorState.COMMITTING);
        new TwoPhaseCommitCoordinator(new CoordinatorLog(path), PARTICIPANTS::get).recover();
        assertEquals(1L, cluster.countOnNode(0, "CL_0"));
        assertEquals(1L, cluster.countOnNode(1, "CL_1"));
        assertEquals(CoordinatorState.COMMITTED, new CoordinatorLog(path).stateOf(gid));
    }

    @Test
    void heuristicDecisionTest() {
        String gid = TwoPhaseCommitCoordinator.newGid();
        prepare(0, gid, "INSERT INTO CL_0 (id, v) VALUES (3, 30)");
        prepare(1, gid, "INSERT INTO CL_1 (id, v) VALUES (4, 40)");
        Path path = tempDir.resolve("heuristic.log");
        CoordinatorLog log = new CoordinatorLog(path);
        log.begin(gid, List.of("node-1", "node-2"));
        log.state(gid, CoordinatorState.PREPARED);
        TwoPhaseCommitCoordinator coordinator = new TwoPhaseCommitCoordinator(new CoordinatorLog(path),
                PARTICIPANTS::get);
        coordinator.resolveHeuristically(gid, HeuristicDecision.ABORT);
        assertEquals(HeuristicDecision.ABORT, coordinator.log().decisionOf(gid));
        assertEquals(0L, cluster.countOnNode(0, "CL_0"));
        assertEquals(0L, cluster.countOnNode(1, "CL_1"));
    }

    private static void prepare(int node, String gid, String sql) {
        DatabaseClient client = new DatabaseClient("localhost", cluster.port(node));
        try {
            client.connect();
            client.executeQuery("BEGIN TRANSACTION");
            client.executeQuery(sql);
            client.executeQuery("PREPARE TRANSACTION '" + gid + "'");
        } finally {
            client.disconnect();
        }
    }
}
