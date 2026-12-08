package diesel.sharding;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("network")
@Isolated
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class BroadcastJoinTest {
    @TempDir
    static Path tempDir;

    private static ShardCluster cluster;
    private static ShardedTableDefinition dim;
    private static String key0;

    @BeforeAll
    static void setUp() throws Exception {
        cluster = ShardCluster.start(tempDir, 2);
        key0 = ShardCreateTest.valueForShard(0, 2);
        execute("CREATE SHARDED TABLE dim (DID LONG PRIMARY KEY, USER_ID STRING, LABEL STRING) "
                + "WITH (sharding_key=USER_ID, shard_count=2, broadcast=true, nodes='" + cluster.nodeSpec() + "')");
        execute("CREATE SHARDED TABLE facts (FID LONG PRIMARY KEY, USER_ID STRING, AMOUNT INTEGER) "
                + "WITH (sharding_key=USER_ID, shard_count=2, nodes='" + cluster.nodeSpec() + "')");
        dim = cluster.coordinator().getShardMap().get("DIM");
        execute("INSERT INTO dim (DID, USER_ID, LABEL) VALUES (1, '" + key0 + "', 'gold')");
        execute("INSERT INTO facts (FID, USER_ID, AMOUNT) VALUES (10, '" + key0 + "', 42)");
    }

    @AfterAll
    static void tearDown() {
        if (cluster != null) {
            cluster.close();
        }
    }

    @Test
    void dimensionIsReplicatedOnEveryNode() {
        assertTrue(dim.isBroadcast());
        for (int node = 0; node < 2; node++) {
            ShardPlacement placement = BroadcastJoinExecutor.placementOnNode(dim, "node-" + (node + 1));
            assertEquals(1L, cluster.countOnNode(node, placement.getPhysicalTable()));
        }
    }

    @Test
    void joinUsesLocalCopyOfDimension() {
        List<Map<String, Object>> rows = select("SELECT d.LABEL AS label, f.AMOUNT AS amount "
                + "FROM facts f JOIN dim d ON f.USER_ID = d.USER_ID");
        assertEquals(1, rows.size());
        assertEquals("gold", rows.get(0).get("LABEL"));
        assertEquals(42L, DistributedSelectTest.number(rows.get(0).get("AMOUNT")));
        String plan = plan("SELECT d.LABEL FROM facts f JOIN dim d ON f.USER_ID = d.USER_ID");
        assertTrue(plan.contains("Distributed JOIN: broadcast"), plan);
    }

    static String plan(String sql) {
        return (String) cluster.coordinator().executeQuery("EXPLAIN " + sql, null);
    }

    @SuppressWarnings("unchecked")
    static List<Map<String, Object>> select(String sql) {
        return (List<Map<String, Object>>) cluster.coordinator().executeQuery(sql, null);
    }

    static void execute(String sql) {
        cluster.coordinator().executeQuery(sql, null);
    }
}
