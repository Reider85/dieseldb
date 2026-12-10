package diesel.optimizer;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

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
import org.junit.jupiter.api.parallel.ResourceLock;

@Tag("query-full")
@ResourceLock("runtime_stats.auto_analyze.enabled")
class AutoUpdateStatsTest {

    @TempDir
    Path tempDir;

    private Database database;
    private String previousAutoAnalyzeSetting;

    @BeforeEach
    void setUp() {
        previousAutoAnalyzeSetting = System.getProperty("runtime_stats.auto_analyze.enabled");
        database = new Database(tempDir.toString());
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
        if (previousAutoAnalyzeSetting == null) {
            System.clearProperty("runtime_stats.auto_analyze.enabled");
        } else {
            System.setProperty("runtime_stats.auto_analyze.enabled", previousAutoAnalyzeSetting);
        }
    }

    @Test
    void staleEstimateByMoreThanTenTimesTriggersAutoAnalyze() {
        Table table = createStaleTable("RS_AUTO_UPDATE");
        long baseline = table.getColumnStatistics().get("ID").getAnalyzedAtMillis();

        String plan = explainAnalyze("SELECT * FROM RS_AUTO_UPDATE WHERE ID > 0");

        assertTrueContainsRuntimeStats(plan);
        await().atMost(10, SECONDS).until(() -> table.getColumnStatistics().get("ID").getAnalyzedAtMillis() > baseline);
        assertEquals(2100, table.getColumnStatistics().get("ID").getRowCount());

        @SuppressWarnings("unchecked")
        List<Map<String, Object>> stats = (List<Map<String, Object>>) database.executeQuery(
                "SELECT * FROM DIESEL_STATS WHERE TABLE_NAME = 'RS_AUTO_UPDATE'", null);
        assertEquals(2, stats.size());
        assertEquals("2100", stats.stream()
                .filter(row -> "ID".equals(row.get("COLUMN_NAME")))
                .findFirst().orElseThrow().get("ROW_COUNT"));
    }

    @Test
    void disabledAutoAnalyzeKeepsStaleStatsButStillRecordsHistory() {
        System.setProperty("runtime_stats.auto_analyze.enabled", "false");
        Table table = createStaleTable("RS_NO_AUTO_UPDATE");
        long baseline = table.getColumnStatistics().get("ID").getAnalyzedAtMillis();

        String plan = explainAnalyze("SELECT * FROM RS_NO_AUTO_UPDATE WHERE ID > 0");

        assertTrueContainsRuntimeStats(plan);
        assertEquals(baseline, table.getColumnStatistics().get("ID").getAnalyzedAtMillis());
        assertEquals(100, table.getColumnStatistics().get("ID").getRowCount());

        @SuppressWarnings("unchecked")
        List<Map<String, Object>> history = (List<Map<String, Object>>) database.executeQuery(
                "SELECT * FROM DIESEL_STATS_HISTORY WHERE TABLE_NAME = 'RS_NO_AUTO_UPDATE'", null);
        assertFalse(history.isEmpty());
    }

    private Table createStaleTable(String name) {
        Map<String, Class<?>> types = new HashMap<>();
        types.put("ID", Long.class);
        types.put("VAL", Integer.class);
        database.createTable(name, List.of("ID", "VAL"), types, null);
        Table table = database.getTable(name);
        table.bulkInsert(buildRows(1, 100));
        database.executeQuery("ANALYZE TABLE " + name, null);
        table.bulkInsert(buildRows(101, 2100));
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

    private static void assertTrueContainsRuntimeStats(String plan) {
        org.junit.jupiter.api.Assertions.assertTrue(plan.contains("Runtime statistics:"), plan);
        org.junit.jupiter.api.Assertions.assertTrue(plan.contains("estimated rows=100"), plan);
        org.junit.jupiter.api.Assertions.assertTrue(plan.contains("actual rows=2100"), plan);
    }
}
