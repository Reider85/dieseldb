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

import static diesel.sharding.DistributedSelectTest.number;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("network")
@Isolated
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class FanOutAggregateTest {
    @TempDir
    static Path tempDir;

    private static ShardCluster cluster;
    private static ShardedTableDefinition definition;
    private static String region0;
    private static String region1;

    @BeforeAll
    static void setUp() throws Exception {
        cluster = ShardCluster.start(tempDir, 2);
        execute("CREATE SHARDED TABLE agg_dist (id LONG PRIMARY KEY, region STRING, amount INTEGER) "
                + "WITH (sharding_key=region, shard_count=2, nodes='" + cluster.nodeSpec() + "')");
        definition = cluster.coordinator().getShardMap().get("AGG_DIST");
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
        for (int i = 1; i <= 6; i++) {
            String region = i <= 3 ? region0 : region1;
            execute("INSERT INTO agg_dist (id, region, amount) VALUES (" + i + ", '" + region + "', " + i + ")");
        }
    }

    @Test
    void sumAndCountMergePartialResults() {
        assertEquals(21L, number(select("SELECT SUM(amount) AS total FROM agg_dist").get(0).get("total")));
        assertEquals(6L, number(select("SELECT COUNT(*) AS cnt FROM agg_dist").get(0).get("cnt")));
        assertEquals(21L, number(select("SELECT SUM(amount) FROM agg_dist").get(0).get("SUM(amount)")));
    }

    @Test
    void minMaxAndAvgMergePartialResults() {
        Map<String, Object> row = select("SELECT MIN(amount) AS mn, MAX(amount) AS mx, AVG(amount) AS av FROM agg_dist").get(0);
        assertEquals(1L, number(row.get("mn")));
        assertEquals(6L, number(row.get("mx")));
        assertEquals(3L, number(row.get("av")));
    }

    @Test
    void groupByRowsMergeAcrossShards() {
        List<Map<String, Object>> rows = select(
                "SELECT region AS reg, SUM(amount) AS total FROM agg_dist GROUP BY region");
        assertEquals(2, rows.size());
        long first = 0;
        long second = 0;
        for (Map<String, Object> row : rows) {
            if (region0.equals(row.get("reg"))) {
                first = number(row.get("total"));
            } else if (region1.equals(row.get("reg"))) {
                second = number(row.get("total"));
            }
        }
        assertEquals(6L, first);
        assertEquals(15L, second);
    }

    @Test
    void explainReportsPartialAggregationAndGroupMerge() {
        String explained = plan("SELECT SUM(amount) AS total FROM agg_dist");
        assertTrue(explained.contains("fan-out=true"), explained);
        assertTrue(explained.contains("Distributed aggregate: SUM(amount) -> partial per shard, coordinator merge"), explained);
        String grouped = plan("SELECT region AS reg, SUM(amount) AS total FROM agg_dist GROUP BY region");
        assertTrue(grouped.contains("Group-by: REGION -> merged at coordinator"), grouped);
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
