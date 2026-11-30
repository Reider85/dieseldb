package diesel;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("perf")
class CtePerformanceTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE CTE_SRC (id LONG PRIMARY KEY, val LONG)", null);
        StringBuilder insert = new StringBuilder("INSERT INTO CTE_SRC (id, val) VALUES ");
        for (int i = 0; i < 2000; i++) {
            if (i > 0) {
                insert.append(", ");
            }
            insert.append('(').append(i).append(", ").append(i * 2).append(')');
        }
        database.executeQuery(insert.toString(), null);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void materializedSingleReference() {
        List<Map<String, Object>> rows = select(
                "WITH large_data AS MATERIALIZED (SELECT id, val FROM CTE_SRC WHERE val > 1000) " +
                        "SELECT COUNT(*) AS count FROM large_data");
        assertEquals(1, rows.size());
        assertEquals(1499L, ((Number) rows.get(0).get("count")).longValue());
    }

    @Test
    void notMaterializedMultipleReferences() {
        List<Map<String, Object>> rows = select(
                "WITH large_data AS NOT MATERIALIZED (SELECT id, val FROM CTE_SRC WHERE val > 1000) " +
                        "SELECT COUNT(*) AS count FROM large_data WHERE val < 2000 " +
                        "UNION ALL " +
                        "SELECT COUNT(*) AS count FROM large_data WHERE val > 3000");
        assertTrue(rows.size() >= 1, "expected rows, got " + rows.size());
    }

    @Test
    void cboDecisionPerformance() {
        long start = System.currentTimeMillis();
        List<Map<String, Object>> rows = select(
                "WITH auto_data AS (SELECT id, val FROM CTE_SRC WHERE val > 1000) " +
                        "SELECT COUNT(*) AS count FROM auto_data WHERE val < 2000");
        long elapsed = System.currentTimeMillis() - start;
        assertEquals(1, rows.size());
        assertTrue(elapsed < 5000, "CBO-decided CTE query should finish within 5s, took " + elapsed);
    }

    @Test
    void explainPerformanceWithCte() {
        long start = System.currentTimeMillis();
        String plan = explain(
                "WITH test_data AS (SELECT id, val FROM CTE_SRC WHERE val > 1000) " +
                        "SELECT COUNT(*) AS count FROM test_data");
        long elapsed = System.currentTimeMillis() - start;
        assertTrue(plan.contains("CTE materialization decisions:"), plan);
        assertTrue(elapsed < 5000, "EXPLAIN with CTE should finish within 5s, took " + elapsed);
    }

    @Test
    void complexCteChain() {
        List<Map<String, Object>> rows = select(
                "WITH processed AS (SELECT id, val FROM CTE_SRC WHERE val > 1000), " +
                        "filtered AS (SELECT id, val FROM processed WHERE val > 2000) " +
                        "SELECT COUNT(*) AS count FROM filtered");
        assertEquals(1, rows.size());
        assertEquals(999L, ((Number) rows.get(0).get("count")).longValue());
    }

    @Test
    void materializedCteResultsAreCorrect() {
        List<Map<String, Object>> rows = select(
                "WITH cached AS MATERIALIZED (SELECT id, val FROM CTE_SRC WHERE val > 3000) " +
                        "SELECT COUNT(*) AS count FROM cached");
        assertEquals(1, rows.size());
        assertEquals(499L, ((Number) rows.get(0).get("count")).longValue());
    }

    private List<Map<String, Object>> select(String sql) {
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows = (List<Map<String, Object>>) database.executeQuery(sql, null);
        return rows;
    }

    private String explain(String sql) {
        return (String) database.executeQuery("EXPLAIN " + sql, null);
    }
}