package diesel.optimizer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import diesel.Database;
import diesel.Table;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

@Tag("query-full")
class RuntimeStatsTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void explainAnalyzeShowsActualAndEstimatedCardinality() {
        Table table = createPopulatedTable("RS_CARDINALITY", 100, 2000);
        assertEquals(100, RuntimeStatisticsCollector.estimatedRows(table));

        String plan = explainAnalyze("SELECT * FROM RS_CARDINALITY WHERE ID > 0");

        assertTrue(plan.contains("Runtime statistics:"), plan);
        assertTrue(plan.contains("scan RS_CARDINALITY: estimated rows=100, actual rows=2100"), plan);
        assertTrue(plan.contains("select RS_CARDINALITY: estimated rows=100, actual rows=2100"), plan);
        assertTrue(plan.contains("elapsed="), plan);

        @SuppressWarnings("unchecked")
        List<Map<String, Object>> history = (List<Map<String, Object>>) database.executeQuery(
                "SELECT * FROM DIESEL_STATS_HISTORY WHERE TABLE_NAME = 'RS_CARDINALITY'", null);
        assertEquals(2, history.size());
        assertTrue(history.stream().anyMatch(row -> "scan".equals(row.get("OPERATOR"))
                && "100".equals(row.get("ESTIMATED_ROWS"))
                && "2100".equals(row.get("ACTUAL_ROWS"))), history.toString());
    }

    @Test
    void runtimeStatsRecordDivergenceAndPersistenceRow() {
        RuntimeStats exact = new RuntimeStats(RuntimeStats.SCAN, "T", 100, 100, 2_000_000L, 1L);
        assertEquals(1.0, exact.divergenceFactor());
        assertFalse(exact.exceedsEstimate(10.0));

        RuntimeStats stale = new RuntimeStats(RuntimeStats.JOIN, "T", 100, 1500, 3_000_000L, 1L);
        assertEquals(15.0, stale.divergenceFactor());
        assertTrue(stale.exceedsEstimate(10.0));
        assertEquals("  join T: estimated rows=100, actual rows=1500, elapsed=3.000 ms", stale.describe());

        Map<String, Object> row = stale.toRow();
        assertEquals("join", row.get("OPERATOR"));
        assertEquals("1500", row.get("ACTUAL_ROWS"));
    }

    private Table createPopulatedTable(String name, int initial, int extra) {
        Map<String, Class<?>> types = new HashMap<>();
        types.put("ID", Long.class);
        types.put("VAL", Integer.class);
        database.createTable(name, List.of("ID", "VAL"), types, null);
        Table table = database.getTable(name);
        table.bulkInsert(buildRows(1, initial));
        database.executeQuery("ANALYZE TABLE " + name, null);
        table.bulkInsert(buildRows(initial + 1, initial + extra));
        return table;
    }

    private static List<Map<String, Object>> buildRows(int from, int to) {
        List<Map<String, Object>> rows = new ArrayList<>(to - from + 1);
        for (int i = from; i <= to; i++) {
            rows.add(Map.of("ID", (long) i, "VAL", i));
        }
        return rows;
    }

    private String explainAnalyze(String sql) {
        return (String) database.executeQuery("EXPLAIN ANALYZE " + sql, null);
    }
}
