package diesel.sharding;

import diesel.Database;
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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

@Tag("network")
@Isolated
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class ShardCreateTest {
    @TempDir
    static Path tempDir;

    private static ShardCluster cluster;

    @BeforeAll
    static void setUp() throws Exception {
        cluster = ShardCluster.start(tempDir, 4);
    }

    @AfterAll
    static void tearDown() {
        if (cluster != null) {
            cluster.close();
        }
    }

    @Test
    void createShardedTablePlacesRowsAcrossNodes() {
        execute("CREATE SHARDED TABLE events (id LONG PRIMARY KEY, region STRING, amount INTEGER) "
                + "WITH (sharding_key=region, shard_count=4, nodes='" + cluster.nodeSpec() + "')");
        ShardedTableDefinition definition = cluster.coordinator().getShardMap().get("EVENTS");
        assertNotNull(definition);
        assertEquals("REGION", definition.getShardKey());
        assertEquals(4, definition.getPlacements().size());
        for (int i = 0; i < 4; i++) {
            ShardPlacement placement = definition.getPlacements().get(i);
            assertEquals(i, placement.getShardId());
            assertEquals("node-" + (i + 1), placement.getNodeId());
        }
        for (int i = 0; i < 4; i++) {
            String region = valueForShard(i, 4);
            execute("INSERT INTO events (id, region, amount) VALUES (" + (i + 1) + ", '" + region + "', " + (i * 10) + ")");
        }
        for (int i = 0; i < 4; i++) {
            String physical = definition.getPlacements().get(i).getPhysicalTable();
            assertEquals(1L, cluster.countOnNode(i, physical));
        }
        assertEquals(0L, cluster.coordinator().getTable("EVENTS").rowCount());
        execute("DROP SHARDED TABLE events");
    }

    @Test
    void shardMapSurvivesCoordinatorRestart() {
        execute("CREATE SHARDED TABLE restarts (id LONG PRIMARY KEY, region STRING) "
                + "WITH (sharding_key=region, shard_count=2, nodes='" + cluster.nodeSpec() + "')");
        String region = valueForShard(1, 2);
        execute("INSERT INTO restarts (id, region) VALUES (42, '" + region + "')");
        Database restarted = cluster.restartCoordinator();
        ShardedTableDefinition definition = restarted.getShardMap().get("RESTARTS");
        assertNotNull(definition);
        assertEquals(2, definition.getPlacements().size());
        assertEquals(definition.getPlacements().get(1).getPhysicalTable(),
                definition.placementFor(region).getPhysicalTable());
        List<Map<String, Object>> rows = select("SELECT id FROM restarts WHERE region = '" + region + "'");
        assertEquals(1, rows.size());
        assertEquals(42L, ((Number) rows.get(0).values().iterator().next()).longValue());
        execute("DROP SHARDED TABLE restarts");
    }

    @Test
    void invalidShardDefinitionIsRejected() {
        assertThrows(IllegalArgumentException.class, () -> execute(
                "CREATE SHARDED TABLE bad (id LONG) WITH (sharding_key=missing, shard_count=2, nodes='"
                        + cluster.nodeSpec() + "')"));
        assertThrows(IllegalArgumentException.class, () -> execute(
                "CREATE SHARDED TABLE bad (id LONG) WITH (sharding_key=id, shard_count=0, nodes='"
                        + cluster.nodeSpec() + "')"));
    }

    static String valueForShard(int target, int shardCount) {
        for (int i = 0; i < 10000; i++) {
            String candidate = "region-" + i;
            if (ShardPlacement.shardFor(candidate, shardCount) == target) {
                return candidate;
            }
        }
        throw new IllegalStateException("No value found for shard " + target);
    }

    private static void execute(String sql) {
        cluster.coordinator().executeQuery(sql, null);
    }

    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> select(String sql) {
        return (List<Map<String, Object>>) cluster.coordinator().executeQuery(sql, null);
    }
}
