package diesel.executor.vectorized;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import diesel.ConfigLoader;
import diesel.Database;
import diesel.Table;
import diesel.expression.sql.SqlMarker;
import diesel.expression.sql.SqlMarkerContext;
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
@ResourceLock(ConfigLoader.EXECUTOR_MODE)
@ResourceLock(ConfigLoader.EXECUTOR_VECTORIZED_ENABLED)
class ModeSwitchTest {

    @TempDir
    Path tempDir;

    private Database database;
    private String originalMode;
    private String originalFlag;

    @BeforeEach
    void setUp() {
        originalMode = System.getProperty(ConfigLoader.EXECUTOR_MODE);
        originalFlag = System.getProperty(ConfigLoader.EXECUTOR_VECTORIZED_ENABLED);
        System.setProperty(ConfigLoader.EXECUTOR_MODE, "row");
        System.setProperty(ConfigLoader.EXECUTOR_VECTORIZED_ENABLED, "false");
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE VMODE (ID INTEGER, GRP INTEGER, VAL INTEGER)", null);
        Table table = database.getTable("VMODE");
        List<Map<String, Object>> rows = new ArrayList<>(3000);
        for (int i = 1; i <= 3000; i++) {
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("ID", i);
            row.put("GRP", i % 3);
            row.put("VAL", i % 100);
            rows.add(row);
        }
        table.bulkInsert(rows);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
        restore(ConfigLoader.EXECUTOR_MODE, originalMode);
        restore(ConfigLoader.EXECUTOR_VECTORIZED_ENABLED, originalFlag);
    }

    @Test
    void modeVectorizedMatchesRowBasedAggregates() {
        String scalar = "SELECT SUM(VAL) AS total, COUNT(*) AS n FROM VMODE WHERE VAL > 5";
        String grouped = "SELECT GRP, COUNT(*) AS n, SUM(VAL) AS s, AVG(VAL) AS a, "
                + "MIN(VAL) AS mn, MAX(VAL) AS mx FROM VMODE GROUP BY GRP";

        List<Map<String, Object>> rowScalar = select(scalar);
        List<Map<String, Object>> rowGrouped = select(grouped);
        System.setProperty(ConfigLoader.EXECUTOR_MODE, "vectorized");
        List<Map<String, Object>> vectorScalar = select(scalar);
        List<Map<String, Object>> vectorGrouped = select(grouped);

        assertEquals(rowScalar, vectorScalar);
        assertEquals(rowGrouped, vectorGrouped);
        assertEquals(1, vectorScalar.size());
        assertEquals(3, vectorGrouped.size());
    }

    @Test
    void explicitRowModeWinsOverEnabledFlag() {
        System.setProperty(ConfigLoader.EXECUTOR_VECTORIZED_ENABLED, "true");
        System.setProperty(ConfigLoader.EXECUTOR_MODE, "row");
        String sql = "EXPLAIN SELECT SUM(VAL) FROM VMODE";

        String plan = (String) database.executeQuery(sql, null);
        assertFalse(plan.contains("Vectorized aggregate: enabled"), plan);
    }

    @Test
    void explainReportsTheAggregateMode() {
        String sql = "EXPLAIN SELECT SUM(VAL) FROM VMODE GROUP BY GRP";
        String rowPlan = (String) database.executeQuery(sql, null);
        assertFalse(rowPlan.contains("Vectorized aggregate: enabled"), rowPlan);

        System.setProperty(ConfigLoader.EXECUTOR_MODE, "vectorized");
        String vectorPlan = (String) database.executeQuery(sql, null);
        assertTrue(vectorPlan.contains("Vectorized aggregate: enabled (batch="), vectorPlan);
    }

    @Test
    void unsetModeFallsBackToLegacyEnabledFlag() {
        System.clearProperty(ConfigLoader.EXECUTOR_MODE);
        System.setProperty(ConfigLoader.EXECUTOR_VECTORIZED_ENABLED, "true");
        String plan = (String) database.executeQuery("EXPLAIN SELECT SUM(VAL) FROM VMODE", null);

        assertTrue(plan.contains("Vectorized aggregate: enabled (batch="), plan);
    }

    @Test
    void staleSqlMarkerScopeDoesNotDisableVectorizedAggregateExplanation() {
        System.setProperty(ConfigLoader.EXECUTOR_MODE, "vectorized");
        SqlMarkerContext.begin();
        try {
            SqlMarkerContext.add(new SqlMarker("__SQL_STALE", "1", false));
            String plan = (String) database.executeQuery("EXPLAIN SELECT SUM(VAL) FROM VMODE", null);
            assertTrue(plan.contains("Vectorized aggregate: enabled (batch="), plan);
        } finally {
            SqlMarkerContext.end();
        }
        assertTrue(SqlMarkerContext.current().isEmpty());
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> select(String sql) {
        return (List<Map<String, Object>>) database.executeQuery(sql, null);
    }

    private static void restore(String key, String value) {
        if (value == null) {
            System.clearProperty(key);
        } else {
            System.setProperty(key, value);
        }
    }
}
