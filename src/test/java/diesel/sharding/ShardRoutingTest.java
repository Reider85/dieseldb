package diesel.sharding;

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
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

@Tag("network")
@Isolated
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class ShardRoutingTest {
    @TempDir
    static Path tempDir;

    private static ShardCluster cluster;
    private static ShardedTableDefinition definition;

    @BeforeAll
    static void setUp() throws Exception {
        cluster = ShardCluster.start(tempDir, 2);
        cluster.coordinator().executeQuery(
                "CREATE SHARDED TABLE routed (id LONG PRIMARY KEY, region STRING, amount INTEGER) "
                        + "WITH (sharding_key=region, shard_count=2, nodes='" + cluster.nodeSpec() + "')", null);
        definition = cluster.coordinator().getShardMap().get("ROUTED");
    }

    @AfterAll
    static void tearDown() {
        if (cluster != null) {
            cluster.close();
        }
    }

    @BeforeEach
    void clear() {
        for (ShardPlacement placement : definition.getPlacements()) {
            int node = placement.getShardId();
            cluster.queryNode(node, "DELETE FROM " + placement.getPhysicalTable());
        }
    }

    @Test
    void insertWithKeyRoutesToExpectedShard() {
        String region0 = ShardCreateTest.valueForShard(0, 2);
        String region1 = ShardCreateTest.valueForShard(1, 2);
        execute("INSERT INTO routed (id, region, amount) VALUES (1, '" + region0 + "', 10)");
        execute("INSERT INTO routed (id, region, amount) VALUES (2, '" + region1 + "', 20)");
        assertEquals(1L, cluster.countOnNode(0, definition.placementFor(region0).getPhysicalTable()));
        assertEquals(1L, cluster.countOnNode(1, definition.placementFor(region1).getPhysicalTable()));
        assertEquals(10L, amountOnNode(0));
        assertEquals(20L, amountOnNode(1));
    }

    @Test
    void updateWithKeyTouchesOnlyTargetShard() {
        String region0 = ShardCreateTest.valueForShard(0, 2);
        String region1 = ShardCreateTest.valueForShard(1, 2);
        execute("INSERT INTO routed (id, region, amount) VALUES (1, '" + region0 + "', 10)");
        execute("INSERT INTO routed (id, region, amount) VALUES (2, '" + region1 + "', 20)");
        execute("UPDATE routed SET amount = 999 WHERE region = '" + region0 + "'");
        assertEquals(999L, amountOnNode(0));
        assertEquals(20L, amountOnNode(1));
    }

    @Test
    void deleteWithKeyTouchesOnlyTargetShard() {
        String region0 = ShardCreateTest.valueForShard(0, 2);
        String region1 = ShardCreateTest.valueForShard(1, 2);
        execute("INSERT INTO routed (id, region, amount) VALUES (1, '" + region0 + "', 10)");
        execute("INSERT INTO routed (id, region, amount) VALUES (2, '" + region1 + "', 20)");
        execute("DELETE FROM routed WHERE region = '" + region0 + "'");
        assertEquals(0L, cluster.countOnNode(0, definition.placementFor(region0).getPhysicalTable()));
        assertEquals(1L, cluster.countOnNode(1, definition.placementFor(region1).getPhysicalTable()));
    }

    @Test
    void updateWithoutKeyFansOut() {
        String region0 = ShardCreateTest.valueForShard(0, 2);
        String region1 = ShardCreateTest.valueForShard(1, 2);
        execute("INSERT INTO routed (id, region, amount) VALUES (1, '" + region0 + "', 10)");
        execute("INSERT INTO routed (id, region, amount) VALUES (2, '" + region1 + "', 20)");
        execute("UPDATE routed SET amount = 7");
        assertEquals(7L, amountOnNode(0));
        assertEquals(7L, amountOnNode(1));
    }

    @Test
    void insertWithoutKeyIsRejected() {
        assertThrows(IllegalArgumentException.class,
                () -> execute("INSERT INTO routed (id, amount) VALUES (5, 50)"));
    }

    private static long amountOnNode(int node) {
        Object result = cluster.queryNode(node,
                "SELECT amount AS amount_val FROM " + definition.getPlacements().get(node).getPhysicalTable());
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows = (List<Map<String, Object>>) result;
        assertEquals(1, rows.size());
        return ((Number) rows.get(0).values().iterator().next()).longValue();
    }

    private static void execute(String sql) {
        cluster.coordinator().executeQuery(sql, null);
    }
}
