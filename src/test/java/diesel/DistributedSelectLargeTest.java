package diesel;

import diesel.sharding.ShardCluster;
import diesel.sharding.ShardedTableDefinition;
import diesel.sharding.ShardPlacement;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("large")
@Isolated
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class DistributedSelectLargeTest {
    private static final int ROWS = 1_000_000;

    @TempDir
    static Path tempDir;

    private static ShardCluster cluster;
    private static ShardedTableDefinition definition;
    private static final String[] REGIONS = new String[4];

    @BeforeAll
    static void setUp() throws Exception {
        cluster = ShardCluster.start(tempDir, 4);
        execute("CREATE SHARDED TABLE large_dist (id LONG PRIMARY KEY, region STRING, amount INTEGER) "
                + "WITH (sharding_key=region, shard_count=4, nodes='" + cluster.nodeSpec() + "')");
        definition = cluster.coordinator().getShardMap().get("LARGE_DIST");
        for (int i = 0; i < 4; i++) {
            REGIONS[i] = valueForShard(i);
            Path csv = tempDir.resolve("shard-" + i + ".csv");
            writeCsv(csv, REGIONS[i], (long) i * ROWS + 1);
            cluster.nodeDatabase(i).bulkLoadCSV(
                    definition.getPlacements().get(i).getPhysicalTable(), csv);
        }
    }

    @AfterAll
    static void tearDown() {
        if (cluster != null) {
            cluster.close();
        }
    }

    @Test
    void keyedCountOverOneMillionRowsRoutesToSingleShard() {
        String explained = plan("SELECT COUNT(*) AS c FROM large_dist WHERE region = '" + REGIONS[2] + "'");
        assertTrue(explained.contains("fan-out=false"), explained);
        assertTrue(explained.contains("shard=2"), explained);
        List<Map<String, Object>> rows = select(
                "SELECT COUNT(*) AS c FROM large_dist WHERE region = '" + REGIONS[2] + "'");
        assertEquals(1, rows.size());
        assertEquals(ROWS, number(rows.get(0).get("c")));
    }

    @Test
    void keyedSumOverOneMillionRowsUsesPartialAggregatePushDown() {
        List<Map<String, Object>> rows = select(
                "SELECT SUM(amount) AS total FROM large_dist WHERE region = '" + REGIONS[1] + "'");
        assertEquals(1, rows.size());
        assertEquals(ROWS, number(rows.get(0).get("total")));
    }

    private static void writeCsv(Path path, String region, long startId) throws IOException {
        try (BufferedWriter writer = Files.newBufferedWriter(path, StandardCharsets.UTF_8)) {
            writer.write("id,region,amount\n");
            StringBuilder line = new StringBuilder();
            for (int i = 0; i < ROWS; i++) {
                line.setLength(0);
                line.append(startId + i).append(',').append(region).append(",1\n");
                writer.write(line.toString());
            }
        }
    }

    private static String valueForShard(int target) {
        for (int i = 0; i < 10000; i++) {
            String candidate = "region-" + i;
            if (ShardPlacement.shardFor(candidate, 4) == target) {
                return candidate;
            }
        }
        throw new IllegalStateException("No value for shard " + target);
    }

    private static long number(Object value) {
        return value instanceof Number number ? number.longValue() : -1L;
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
