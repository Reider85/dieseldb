package diesel.optimizer;

import static org.junit.jupiter.api.Assertions.assertEquals;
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
import org.junit.jupiter.api.parallel.ResourceLock;

@Tag("query-full")
@ResourceLock("plan_feedback.enabled")
@ResourceLock("runtime_stats.auto_analyze.enabled")
class PlanFeedbackTest {

    private static final String TABLE = "PF_CARDINALITY";
    private static final String SQL = "SELECT * FROM " + TABLE + " WHERE ID > 0";

    @TempDir
    Path tempDir;

    private Database database;
    private String previousAutoAnalyzeSetting;

    @BeforeEach
    void setUp() {
        previousAutoAnalyzeSetting = System.getProperty("runtime_stats.auto_analyze.enabled");
        System.setProperty("runtime_stats.auto_analyze.enabled", "false");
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
    void repeatedQueryUsesLearnedActualCardinality() {
        createStaleTable();

        String first = explainAnalyze(SQL);
        assertTrue(first.contains("scan " + TABLE + ": estimated rows=100, actual rows=2100"), first);

        String second = explainAnalyze(SQL);
        assertTrue(second.contains("scan " + TABLE + ": estimated rows=1000, actual rows=2100"), second);

        List<Map<String, Object>> feedback = select("SELECT * FROM DIESEL_PLAN_FEEDBACK WHERE TABLE_NAME = '"
                + TABLE + "'");
        assertEquals(1, feedback.size(), feedback.toString());
        assertEquals(Database.normalizedSqlKey(SQL), feedback.get(0).get("QUERY_HASH"));
        assertEquals("scan", feedback.get(0).get("OPERATOR"));
        assertEquals("100", feedback.get(0).get("ESTIMATED_ROWS"));
        assertEquals("2100", feedback.get(0).get("ACTUAL_ROWS"));
    }

    @Test
    void feedbackPersistsAcrossDatabaseReopen() {
        createStaleTable();
        explainAnalyze(SQL);
        database.close();

        database = new Database(tempDir.toString());
        String plan = explainAnalyze(SQL);
        assertTrue(plan.contains("scan " + TABLE + ": estimated rows=1000, actual rows=2100"), plan);
    }

    @Test
    void resetPlanFeedbackRemovesCorrection() {
        createStaleTable();
        explainAnalyze(SQL);
        String beforeReset = explainAnalyze(SQL);
        assertTrue(beforeReset.contains("estimated rows=1000"), beforeReset);

        assertEquals("Plan feedback cleared", database.executeQuery("RESET PLAN FEEDBACK", null));
        assertTrue(select("SELECT * FROM DIESEL_PLAN_FEEDBACK").isEmpty());

        String afterReset = explainAnalyze(SQL);
        assertTrue(afterReset.contains("scan " + TABLE + ": estimated rows=100, actual rows=2100"), afterReset);
    }

    private void createStaleTable() {
        Map<String, Class<?>> types = new HashMap<>();
        types.put("ID", Long.class);
        types.put("VAL", Integer.class);
        database.createTable(TABLE, List.of("ID", "VAL"), types, null);
        Table table = database.getTable(TABLE);
        table.bulkInsert(buildRows(1, 100));
        database.executeQuery("ANALYZE TABLE " + TABLE, null);
        table.bulkInsert(buildRows(101, 2100));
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

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> select(String sql) {
        return (List<Map<String, Object>>) database.executeQuery(sql, null);
    }
}
