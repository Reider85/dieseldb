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
class PushDownTest {
    @TempDir
    static Path tempDir;

    private static ShardCluster cluster;
    private static String region0;
    private static String region1;

    @BeforeAll
    static void setUp() throws Exception {
        cluster = ShardCluster.start(tempDir, 2);
        execute("CREATE SHARDED TABLE push_down (id LONG PRIMARY KEY, region STRING, amount INTEGER) "
                + "WITH (sharding_key=region, shard_count=2, nodes='" + cluster.nodeSpec() + "')");
        region0 = ShardCreateTest.valueForShard(0, 2);
        region1 = ShardCreateTest.valueForShard(1, 2);
        execute("INSERT INTO push_down (id, region, amount) VALUES (1, '" + region0 + "', 10)");
        execute("INSERT INTO push_down (id, region, amount) VALUES (2, '" + region1 + "', 20)");
    }

    @AfterAll
    static void tearDown() {
        if (cluster != null) {
            cluster.close();
        }
    }

    @Test
    void keyedWhereIsPushedToOneShard() {
        String plan = plan("SELECT * FROM push_down WHERE region = '" + region1 + "'");
        assertTrue(plan.contains("fan-out=false"), plan);
        assertTrue(plan.contains("shard=1"), plan);
        assertTrue(plan.contains("Push-down: WHERE region = '" + region1 + "' -> shard 1"), plan);
        assertEquals(1, select("SELECT id AS id_val FROM push_down WHERE region = '" + region1 + "'").size());
    }

    @Test
    void whereWithoutShardingKeyIsPushedToAllShards() {
        String plan = plan("SELECT * FROM push_down WHERE amount > 0");
        assertTrue(plan.contains("fan-out=true"), plan);
        assertTrue(plan.contains("Push-down: WHERE amount > 0 -> all shards (fan-out)"), plan);
        assertEquals(2, select("SELECT id AS id_val FROM push_down WHERE amount > 0").size());
    }

    @Test
    void keyedAggregateReportsNoCoordinatorMerge() {
        String plan = plan("SELECT SUM(amount) AS total FROM push_down WHERE region = '" + region0 + "'");
        assertTrue(plan.contains("Distributed aggregate: SUM(amount) -> single shard, no merge"), plan);
        assertEquals(10L, DistributedSelectTest.number(
                select("SELECT SUM(amount) AS total FROM push_down WHERE region = '" + region0 + "'")
                        .get(0).get("total")));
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
