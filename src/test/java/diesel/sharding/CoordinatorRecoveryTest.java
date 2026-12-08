package diesel.sharding;

import diesel.Database;
import diesel.tx.CoordinatorLog;
import diesel.tx.CoordinatorState;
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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("network")
@Isolated
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class CoordinatorRecoveryTest {
    @TempDir
    static Path tempDir;

    private static ShardCluster cluster;
    private static String table0;
    private static String table1;

    @BeforeAll
    static void setUp() throws Exception {
        cluster = ShardCluster.start(tempDir, 2);
        cluster.coordinator().executeQuery("CREATE SHARDED TABLE recovery_events "
                + "(id LONG PRIMARY KEY, region STRING) WITH (sharding_key=region, shard_count=2, nodes='"
                + cluster.nodeSpec() + "')", null);
        ShardedTableDefinition definition = cluster.coordinator().getShardMap().get("RECOVERY_EVENTS");
        table0 = definition.getPlacements().get(0).getPhysicalTable();
        table1 = definition.getPlacements().get(1).getPhysicalTable();
    }

    @AfterAll
    static void tearDown() {
        if (cluster != null) {
            cluster.close();
        }
    }

    @BeforeEach
    void clearRows() {
        cluster.queryNode(0, "DELETE FROM " + table0);
        cluster.queryNode(1, "DELETE FROM " + table1);
    }

    @Test
    void coordinatorRestartFinishesInDoubtTransaction() {
        String gid = TwoPhaseCommitCoordinator.newGid();
        cluster.prepare(0, gid, "INSERT INTO " + table0 + " (id, region) VALUES (1, 'a')");
        cluster.prepare(1, gid, "INSERT INTO " + table1 + " (id, region) VALUES (2, 'b')");

        Path path = cluster.coordinatorLogPath();
        CoordinatorLog log = new CoordinatorLog(path);
        log.begin(gid, java.util.List.of("node-1", "node-2"));
        log.state(gid, CoordinatorState.PREPARED);
        log.state(gid, CoordinatorState.COMMITTING);
        log.close();

        Database restarted = cluster.restartCoordinator();
        restarted.recoverTwoPhaseTransactions();

        assertEquals(1L, cluster.countOnNode(0, table0));
        assertEquals(1L, cluster.countOnNode(1, table1));
        CoordinatorLog recovered = new CoordinatorLog(path);
        assertEquals(CoordinatorState.COMMITTED, recovered.stateOf(gid));
        assertTrue(recovered.incomplete().isEmpty());
    }
}
