package diesel.executor.parallel;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import diesel.ConfigLoader;
import diesel.Database;
import diesel.Table;
import diesel.optimizer.ParallelCostModel;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.ResourceLock;

@Tag("query")
@ResourceLock(ConfigLoader.PARALLEL_SCAN_ENABLED)
@ResourceLock(ConfigLoader.MAX_PARALLEL_WORKERS)
@ResourceLock(ConfigLoader.PARALLEL_ADAPTIVE_CARDINALITY_THRESHOLD)
@ResourceLock(ParallelCostModel.PARALLEL_SETUP_COST)
@ResourceLock(ParallelCostModel.PARALLEL_TUPLE_COST)
class ParallelScanTest {

    private static final int ROWS = 2500;

    @TempDir
    Path tempDir;

    private Database database;
    private String originalFlag;
    private String originalWorkers;
    private String originalThreshold;
    private String originalSetupCost;
    private String originalTupleCost;

    @BeforeEach
    void setUp() {
        originalFlag = System.getProperty(ConfigLoader.PARALLEL_SCAN_ENABLED);
        originalWorkers = System.getProperty(ConfigLoader.MAX_PARALLEL_WORKERS);
        originalThreshold = System.getProperty(ConfigLoader.PARALLEL_ADAPTIVE_CARDINALITY_THRESHOLD);
        originalSetupCost = System.getProperty(ParallelCostModel.PARALLEL_SETUP_COST);
        originalTupleCost = System.getProperty(ParallelCostModel.PARALLEL_TUPLE_COST);
        System.setProperty(ConfigLoader.PARALLEL_SCAN_ENABLED, "true");
        System.setProperty(ConfigLoader.MAX_PARALLEL_WORKERS, "4");
        System.setProperty(ConfigLoader.PARALLEL_ADAPTIVE_CARDINALITY_THRESHOLD, "1");
        System.setProperty(ParallelCostModel.PARALLEL_SETUP_COST, "0");
        System.setProperty(ParallelCostModel.PARALLEL_TUPLE_COST, "0");
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE PSCAN (ID INTEGER, VAL DOUBLE, NAME STRING)", null);
        Table table = database.getTable("PSCAN");
        List<Map<String, Object>> rows = new ArrayList<>(ROWS);
        for (int i = 1; i <= ROWS; i++) {
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("ID", i);
            row.put("VAL", i == 7 ? null : i / 2.0d);
            row.put("NAME", "n" + i);
            rows.add(row);
        }
        table.bulkInsert(rows);
        database.executeQuery("DELETE FROM PSCAN WHERE ID = 3", null);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
        restore(ConfigLoader.PARALLEL_SCAN_ENABLED, originalFlag);
        restore(ConfigLoader.MAX_PARALLEL_WORKERS, originalWorkers);
        restore(ConfigLoader.PARALLEL_ADAPTIVE_CARDINALITY_THRESHOLD, originalThreshold);
        restore(ParallelCostModel.PARALLEL_SETUP_COST, originalSetupCost);
        restore(ParallelCostModel.PARALLEL_TUPLE_COST, originalTupleCost);
    }

    @Test
    void parallelAggregatesMatchSequentialResults() {
        String sql = "SELECT SUM(VAL), COUNT(*), MIN(VAL), MAX(VAL) FROM PSCAN";
        Object parallel = database.executeQuery(sql, null);
        System.setProperty(ConfigLoader.PARALLEL_SCAN_ENABLED, "false");
        try {
            assertEquals(database.executeQuery(sql, null), parallel);
        } finally {
            System.setProperty(ConfigLoader.PARALLEL_SCAN_ENABLED, "true");
        }
    }

    @Test
    void gatherKeepsRawRowOrderAndSkipsDeletedRows() {
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows =
                (List<Map<String, Object>>) database.executeQuery("SELECT ID FROM PSCAN", null);
        assertEquals(ROWS - 1, rows.size());
        assertEquals(1, rows.get(0).get("ID"));
        assertEquals(2, rows.get(1).get("ID"));
        assertFalse(rows.stream().anyMatch(row -> Integer.valueOf(3).equals(row.get("ID"))));
        assertEquals(ROWS, rows.get(rows.size() - 1).get("ID"));

        List<List<Map<String, Object>>> parts = ParallelScanExecutor.scan(database.getTable("PSCAN"), 4);
        assertEquals(4, parts.size());
        assertEquals(rows.size(), GatherNode.gather(parts).size());
    }

    @Test
    void explainReportsParallelScanOnlyWhenEnabled() {
        String sql = "EXPLAIN SELECT ID FROM PSCAN";
        String enabled = (String) database.executeQuery(sql, null);
        assertTrue(enabled.contains("Parallel Scan PSCAN (workers=4, ranges=4)"), enabled);

        System.setProperty(ConfigLoader.PARALLEL_SCAN_ENABLED, "false");
        try {
            String disabled = (String) database.executeQuery(sql, null);
            assertFalse(disabled.contains("Parallel Scan"), disabled);
        } finally {
            System.setProperty(ConfigLoader.PARALLEL_SCAN_ENABLED, "true");
        }
    }

    @Test
    void setAndResetMaxParallelWorkersChangeTheRanges() {
        database.executeQuery("SET max_parallel_workers = 2", null);
        String plan = (String) database.executeQuery("EXPLAIN SELECT ID FROM PSCAN", null);
        assertTrue(plan.contains("Parallel Scan PSCAN (workers=2, ranges=2)"), plan);

        database.executeQuery("RESET max_parallel_workers", null);
        String resetPlan = (String) database.executeQuery("EXPLAIN SELECT ID FROM PSCAN", null);
        assertTrue(resetPlan.contains("Parallel Scan PSCAN (workers=4, ranges=4)"), resetPlan);
    }

    private static void restore(String key, String value) {
        if (value == null) {
            System.clearProperty(key);
        } else {
            System.setProperty(key, value);
        }
    }
}
