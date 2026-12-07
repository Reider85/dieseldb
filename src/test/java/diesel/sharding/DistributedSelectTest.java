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
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("network")
@Isolated
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class DistributedSelectTest {
    @TempDir
    static Path tempDir;

    private static ShardCluster cluster;
    private static ShardedTableDefinition definition;
    private static String region0;
    private static String region1;

    @BeforeAll
    static void setUp() throws Exception {
        cluster = ShardCluster.start(tempDir, 2);
        execute("CREATE SHARDED TABLE dist_select (id LONG PRIMARY KEY, region STRING, amount INTEGER) "
                + "WITH (sharding_key=region, shard_count=2, nodes='" + cluster.nodeSpec() + "')");
        definition = cluster.coordinator().getShardMap().get("DIST_SELECT");
        region0 = ShardCreateTest.valueForShard(0, 2);
        region1 = ShardCreateTest.valueForShard(1, 2);
    }

    @AfterAll
    static void tearDown() {
        if (cluster != null) {
            cluster.close();
        }
    }

    @BeforeEach
    void seed() {
        for (ShardPlacement placement : definition.getPlacements()) {
            cluster.queryNode(placement.getShardId(), "DELETE FROM " + placement.getPhysicalTable());
        }
        execute("INSERT INTO dist_select (id, region, amount) VALUES (1, '" + region0 + "', 10)");
        execute("INSERT INTO dist_select (id, region, amount) VALUES (2, '" + region1 + "', 20)");
    }

    @Test
    void keyedCountReadsOnlyTargetShard() {
        List<Map<String, Object>> rows = select(
                "SELECT COUNT(*) AS c FROM dist_select WHERE region = '" + region1 + "'");
        assertEquals(1, rows.size());
        assertEquals(1L, number(rows.get(0).get("c")));
        String plan = plan("SELECT COUNT(*) AS c FROM dist_select WHERE region = '" + region1 + "'");
        assertTrue(plan.contains("fan-out=false"), plan);
        assertTrue(plan.contains("shard=1"), plan);
        assertEquals(0L, cluster.coordinator().getTable("DIST_SELECT").rowCount());
        assertEquals(1L, cluster.countOnNode(1, definition.placementFor(region1).getPhysicalTable()));
    }

    @Test
    void fanOutSelectMergesAllShards() {
        List<Map<String, Object>> rows = select("SELECT id AS id_val FROM dist_select");
        assertEquals(2, rows.size());
    }

    @Test
    void keyedAggregateKeepsResultAlias() {
        List<Map<String, Object>> rows = select(
                "SELECT SUM(amount) AS total FROM dist_select WHERE region = '" + region0 + "'");
        assertEquals(1, rows.size());
        assertEquals(10L, number(rows.get(0).get("total")));
    }

    static long number(Object value) {
        return value instanceof Number number ? number.longValue() : -1L;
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
