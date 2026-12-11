package diesel.executor.parallel;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import diesel.ConfigLoader;
import diesel.Database;
import diesel.Table;
import diesel.optimizer.ParallelCostModel;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.ResourceLock;

@Tag("query")
@ResourceLock(ConfigLoader.PARALLEL_SCAN_ENABLED)
@ResourceLock(ConfigLoader.PARALLEL_AGGREGATION_ENABLED)
@ResourceLock(ConfigLoader.MAX_PARALLEL_WORKERS)
@ResourceLock(ConfigLoader.PARALLEL_ADAPTIVE_CARDINALITY_THRESHOLD)
@ResourceLock(ParallelCostModel.PARALLEL_SETUP_COST)
@ResourceLock(ParallelCostModel.PARALLEL_TUPLE_COST)
class PartitionAwareTest {

    private static final int PARTITIONS = 12;
    private static final int PER_PARTITION = 120;

    @TempDir
    Path tempDir;

    private Database database;
    private Map<String, String> original;

    @BeforeEach
    void setUp() {
        original = new LinkedHashMap<>();
        save(ConfigLoader.PARALLEL_SCAN_ENABLED, "true");
        save(ConfigLoader.PARALLEL_AGGREGATION_ENABLED, "false");
        save(ConfigLoader.MAX_PARALLEL_WORKERS, "12");
        save(ConfigLoader.PARALLEL_ADAPTIVE_CARDINALITY_THRESHOLD, "1");
        save(ParallelCostModel.PARALLEL_SETUP_COST, "0");
        save(ParallelCostModel.PARALLEL_TUPLE_COST, "0");

        database = new Database(tempDir.toString());
        StringBuilder sql = new StringBuilder("CREATE TABLE PPART (ID INTEGER, GRP STRING) PARTITION BY LIST (GRP) (");
        for (int i = 0; i < PARTITIONS; i++) {
            if (i > 0) {
                sql.append(", ");
            }
            sql.append("PARTITION p").append(i).append(" VALUES IN ('g").append(i).append("')");
        }
        sql.append(')');
        database.executeQuery(sql.toString(), null);

        Table table = database.getTable("PPART");
        List<Map<String, Object>> rows = new ArrayList<>(PARTITIONS * PER_PARTITION);
        for (int i = 0; i < PARTITIONS; i++) {
            for (int j = 0; j < PER_PARTITION; j++) {
                Map<String, Object> row = new LinkedHashMap<>();
                row.put("ID", i * PER_PARTITION + j + 1);
                row.put("GRP", "g" + i);
                rows.add(row);
            }
        }
        table.bulkInsert(rows);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
        original.forEach(PartitionAwareTest::restore);
    }

    @Test
    void twelvePartitionsUseTwelveWorkers() {
        Table table = database.getTable("PPART");
        assertEquals(PARTITIONS, PartitionAwareParallelScan.partitionCount(table));
        List<List<Map<String, Object>>> parts = PartitionAwareParallelScan.scan(table, PARTITIONS);
        assertEquals(PARTITIONS, parts.size());
        int total = 0;
        for (int i = 0; i < parts.size(); i++) {
            String expected = "g" + i;
            assertEquals(PER_PARTITION, parts.get(i).size(), "partition " + expected);
            assertTrue(parts.get(i).stream().allMatch(row -> expected.equals(row.get("GRP"))));
            total += parts.get(i).size();
        }
        assertEquals(PARTITIONS * PER_PARTITION, total);
    }

    @Test
    void selectReturnsEveryPartitionRowExactlyOnce() {
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows =
                (List<Map<String, Object>>) database.executeQuery("SELECT ID FROM PPART", null);
        assertEquals(PARTITIONS * PER_PARTITION, rows.size());
        Set<Object> ids = new HashSet<>();
        for (Map<String, Object> row : rows) {
            assertTrue(ids.add(row.get("ID")), "duplicate row " + row.get("ID"));
        }
        assertEquals(PARTITIONS * PER_PARTITION, ids.size());
    }

    @Test
    void nonPartitionedTableFallsBackToRangeSplit() {
        database.executeQuery("CREATE TABLE PNORMAL (ID INTEGER)", null);
        Table table = database.getTable("PNORMAL");
        List<Map<String, Object>> rows = new ArrayList<>(120);
        for (int i = 1; i <= 120; i++) {
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("ID", i);
            rows.add(row);
        }
        table.bulkInsert(rows);
        assertEquals(0, PartitionAwareParallelScan.partitionCount(table));
        List<List<Map<String, Object>>> parts = PartitionAwareParallelScan.scan(table, 4);
        assertEquals(4, parts.size());
        assertEquals(120, GatherNode.gather(parts).size());
    }

    @Test
    void explainReportsOneRangePerPartition() {
        String plan = (String) database.executeQuery("EXPLAIN SELECT ID FROM PPART", null);
        assertTrue(plan.contains("Parallel Scan PPART (workers=12, ranges=12)"), plan);
    }

    private void save(String key, String value) {
        original.put(key, System.getProperty(key));
        System.setProperty(key, value);
    }

    private static void restore(String key, String value) {
        if (value == null) {
            System.clearProperty(key);
        } else {
            System.setProperty(key, value);
        }
    }
}
