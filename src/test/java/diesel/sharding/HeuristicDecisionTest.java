package diesel.sharding;

import diesel.tx.CoordinatorLog;
import diesel.tx.CoordinatorState;
import diesel.tx.HeuristicDecision;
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
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("network")
@Isolated
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class HeuristicDecisionTest {
    @TempDir
    static Path tempDir;

    private static ShardCluster cluster;
    private static String table0;
    private static String table1;

    @BeforeAll
    static void setUp() throws Exception {
        cluster = ShardCluster.start(tempDir, 2);
        cluster.coordinator().executeQuery("CREATE SHARDED TABLE heuristic_events "
                + "(id LONG PRIMARY KEY, region STRING) WITH (sharding_key=region, shard_count=2, nodes='"
                + cluster.nodeSpec() + "')", null);
        ShardedTableDefinition definition = cluster.coordinator().getShardMap().get("HEURISTIC_EVENTS");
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
    void dbaResolvesInDoubtTransactionWhenParticipantIsUnavailable() {
        String commitGid = TwoPhaseCommitCoordinator.newGid();
        String abortGid = TwoPhaseCommitCoordinator.newGid();
        cluster.prepare(0, commitGid, "INSERT INTO " + table0 + " (id, region) VALUES (1, 'commit')");
        cluster.prepare(0, abortGid, "INSERT INTO " + table0 + " (id, region) VALUES (2, 'abort')");
        cluster.prepare(1, commitGid, "INSERT INTO " + table1 + " (id, region) VALUES (3, 'commit')");
        cluster.prepare(1, abortGid, "INSERT INTO " + table1 + " (id, region) VALUES (4, 'abort')");

        CoordinatorLog log = cluster.coordinator().getTwoPhaseCoordinator().log();
        log.begin(commitGid, List.of("node-1", "node-2"));
        log.state(commitGid, CoordinatorState.PREPARED);
        log.begin(abortGid, List.of("node-1", "node-2"));
        log.state(abortGid, CoordinatorState.PREPARED);

        cluster.stopNode(1);

        cluster.coordinator().executeQuery("HEURISTIC COMMIT '" + commitGid + "'", null);
        cluster.coordinator().executeQuery("HEURISTIC ABORT '" + abortGid + "'", null);

        CoordinatorLog resolved = new CoordinatorLog(cluster.coordinatorLogPath());
        assertEquals(HeuristicDecision.COMMIT, resolved.decisionOf(commitGid));
        assertEquals(CoordinatorState.HEURISTIC, resolved.stateOf(commitGid));
        assertEquals(HeuristicDecision.ABORT, resolved.decisionOf(abortGid));
        assertEquals(CoordinatorState.HEURISTIC, resolved.stateOf(abortGid));
        assertTrue(resolved.incomplete().isEmpty());
        assertEquals(1L, cluster.countOnNode(0, table0));
    }
}
