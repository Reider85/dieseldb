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
class DistributedTxTest {
    @TempDir
    static Path tempDir;

    private static ShardCluster cluster;
    private static ShardedTableDefinition definition;
    private static String key0;
    private static String key1;

    @BeforeAll
    static void setUp() throws Exception {
        cluster = ShardCluster.start(tempDir, 2);
        execute("CREATE SHARDED TABLE tx_items (id LONG PRIMARY KEY, user_id STRING, qty INTEGER) "
                + "WITH (sharding_key=user_id, shard_count=2, nodes='" + cluster.nodeSpec() + "')");
        definition = cluster.coordinator().getShardMap().get("TX_ITEMS");
        key0 = ShardCreateTest.valueForShard(0, 2);
        key1 = ShardCreateTest.valueForShard(1, 2);
    }

    @AfterAll
    static void tearDown() {
        if (cluster != null) {
            cluster.close();
        }
    }

    @Test
    void multiRowInsertCommitsOnBothShardsAtomically() {
        execute("INSERT INTO tx_items (id, user_id, qty) VALUES (1, '" + key0 + "', 5), (2, '" + key1 + "', 7)");
        assertEquals(1L, cluster.countOnNode(0, definition.placementFor(key0).getPhysicalTable()));
        assertEquals(1L, cluster.countOnNode(1, definition.placementFor(key1).getPhysicalTable()));
        List<Map<String, Object>> rows = select("SELECT id AS id FROM tx_items");
        assertEquals(2, rows.size());
        assertTrue(cluster.coordinator().getTwoPhaseCoordinator().log().incomplete().isEmpty());
    }

    @Test
    void broadcastRowsAreReplicatedInOneDistributedTransaction() {
        execute("CREATE SHARDED TABLE tx_dim (id LONG PRIMARY KEY, user_id STRING, label STRING) "
                + "WITH (sharding_key=user_id, shard_count=2, broadcast=true, nodes='" + cluster.nodeSpec() + "')");
        ShardedTableDefinition dim = cluster.coordinator().getShardMap().get("TX_DIM");
        execute("INSERT INTO tx_dim (id, user_id, label) VALUES (1, '" + key0 + "', 'a'), (2, '" + key1 + "', 'b')");
        for (int node = 0; node < 2; node++) {
            ShardPlacement placement = BroadcastJoinExecutor.placementOnNode(dim, "node-" + (node + 1));
            assertEquals(2L, cluster.countOnNode(node, placement.getPhysicalTable()));
        }
    }

    @SuppressWarnings("unchecked")
    static List<Map<String, Object>> select(String sql) {
        return (List<Map<String, Object>>) cluster.coordinator().executeQuery(sql, null);
    }

    static void execute(String sql) {
        cluster.coordinator().executeQuery(sql, null);
    }
}
