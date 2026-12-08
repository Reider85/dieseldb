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
class ColocatedJoinTest {
    @TempDir
    static Path tempDir;

    private static ShardCluster cluster;
    private static String key0;
    private static String key1;

    @BeforeAll
    static void setUp() throws Exception {
        cluster = ShardCluster.start(tempDir, 2);
        key0 = ShardCreateTest.valueForShard(0, 2);
        key1 = ShardCreateTest.valueForShard(1, 2);
        execute("CREATE SHARDED TABLE users (UID LONG PRIMARY KEY, USER_ID STRING, NAME STRING) "
                + "WITH (sharding_key=USER_ID, shard_count=2, nodes='" + cluster.nodeSpec() + "')");
        execute("CREATE SHARDED TABLE orders (OID LONG PRIMARY KEY, USER_ID STRING, AMOUNT INTEGER) "
                + "WITH (sharding_key=USER_ID, shard_count=2, nodes='" + cluster.nodeSpec() + "')");
        execute("INSERT INTO users (UID, USER_ID, NAME) VALUES (1, '" + key0 + "', 'alice')");
        execute("INSERT INTO users (UID, USER_ID, NAME) VALUES (2, '" + key1 + "', 'bob')");
        execute("INSERT INTO orders (OID, USER_ID, AMOUNT) VALUES (10, '" + key0 + "', 100)");
        execute("INSERT INTO orders (OID, USER_ID, AMOUNT) VALUES (20, '" + key1 + "', 200)");
    }

    @AfterAll
    static void tearDown() {
        if (cluster != null) {
            cluster.close();
        }
    }

    @Test
    void joinRunsLocallyOnEveryShardWithoutRepartition() {
        List<Map<String, Object>> rows = select("SELECT u.NAME AS name, o.AMOUNT AS amount "
                + "FROM users u JOIN orders o ON u.USER_ID = o.USER_ID");
        assertEquals(2, rows.size(), "rows=" + rows + " plan=" + plan("SELECT u.NAME, o.AMOUNT FROM users u "
                + "JOIN orders o ON u.USER_ID = o.USER_ID"));
        long total = rows.stream().mapToLong(r -> DistributedSelectTest.number(r.get("AMOUNT"))).sum();
        assertEquals(300L, total);
        assertEquals(0L, cluster.coordinator().getTable("USERS").rowCount());
        assertEquals(0L, cluster.coordinator().getTable("ORDERS").rowCount());
    }

    @Test
    void explainShowsCoLocatedJoin() {
        String plan = plan("SELECT u.NAME FROM users u JOIN orders o ON u.USER_ID = o.USER_ID");
        assertTrue(plan.contains("Distributed JOIN: co-located"), plan);
        assertTrue(plan.contains("no repartition"), plan);
        assertTrue(plan.contains("fan-out=true"), plan);
    }

    @Test
    void keyedJoinReadsOnlyOneShard() {
        List<Map<String, Object>> rows = select("SELECT u.NAME AS name FROM users u "
                + "JOIN orders o ON u.USER_ID = o.USER_ID WHERE u.USER_ID = '" + key1 + "'");
        assertEquals(1, rows.size());
        String plan = plan("SELECT u.NAME FROM users u JOIN orders o ON u.USER_ID = o.USER_ID "
                + "WHERE u.USER_ID = '" + key1 + "'");
        assertTrue(plan.contains("fan-out=false"), plan);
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
