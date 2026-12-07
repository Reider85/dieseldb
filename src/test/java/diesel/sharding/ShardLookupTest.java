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
class ShardLookupTest {
    @TempDir
    static Path tempDir;

    private static ShardCluster cluster;
    private static ShardedTableDefinition definition;
    private static String region0;
    private static String region1;

    @BeforeAll
    static void setUp() throws Exception {
        cluster = ShardCluster.start(tempDir, 2);
        cluster.coordinator().executeQuery(
                "CREATE SHARDED TABLE lookup (id LONG PRIMARY KEY, region STRING, amount INTEGER) "
                        + "WITH (sharding_key=region, shard_count=2, nodes='" + cluster.nodeSpec() + "')", null);
        definition = cluster.coordinator().getShardMap().get("LOOKUP");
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
        execute("INSERT INTO lookup (id, region, amount) VALUES (1, '" + region0 + "', 10)");
        execute("INSERT INTO lookup (id, region, amount) VALUES (2, '" + region1 + "', 20)");
    }

    @Test
    void explainWithKeyShowsOneShardNoFanOut() {
        String plan = plan("SELECT * FROM lookup WHERE region = '" + region1 + "'");
        assertTrue(plan.contains("fan-out=false"), plan);
        assertTrue(plan.contains("shard=1"), plan);
        assertTrue(plan.contains("node-2"), plan);
        assertTrue(plan.contains(definition.placementFor(region1).getPhysicalTable()), plan);
    }

    @Test
    void selectWithKeyReadsOnlyTargetShard() {
        List<Map<String, Object>> rows = select("SELECT id AS id_val FROM lookup WHERE region = '" + region1 + "'");
        assertEquals(1, rows.size());
        assertEquals(2L, ((Number) rows.get(0).values().iterator().next()).longValue());
        assertEquals(1L, cluster.countOnNode(1, definition.placementFor(region1).getPhysicalTable()));
    }

    @Test
    void explainWithoutKeyShowsFanOut() {
        String plan = plan("SELECT * FROM lookup");
        assertTrue(plan.contains("fan-out=true"), plan);
        assertTrue(plan.contains("shards=[0, 1]"), plan);
    }

    @Test
    void selectWithoutKeyMergesAllShards() {
        List<Map<String, Object>> rows = select("SELECT id AS id_val FROM lookup");
        assertEquals(2, rows.size());
    }

    private static String plan(String sql) {
        return (String) cluster.coordinator().executeQuery("EXPLAIN " + sql, null);
    }

    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> select(String sql) {
        return (List<Map<String, Object>>) cluster.coordinator().executeQuery(sql, null);
    }

    private static void execute(String sql) {
        cluster.coordinator().executeQuery(sql, null);
    }
}
