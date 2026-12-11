package diesel.executor.vectorized;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import diesel.ConfigLoader;
import diesel.Database;
import diesel.Table;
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
@ResourceLock(ConfigLoader.EXECUTOR_VECTORIZED_ENABLED)
@ResourceLock(ConfigLoader.EXECUTOR_MODE)
class VectorizedSelectTest {

    @TempDir
    Path tempDir;

    private Database database;
    private String originalFlag;

    @BeforeEach
    void setUp() {
        originalFlag = System.getProperty(ConfigLoader.EXECUTOR_VECTORIZED_ENABLED);
        System.setProperty(ConfigLoader.EXECUTOR_VECTORIZED_ENABLED, "true");
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE VSEL (ID INTEGER, VAL DOUBLE, NAME STRING)", null);
        Table table = database.getTable("VSEL");
        List<Map<String, Object>> rows = new ArrayList<>(2500);
        for (int i = 1; i <= 2500; i++) {
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("ID", i);
            row.put("VAL", i == 7 ? null : i / 2.0d);
            row.put("NAME", "v" + i);
            rows.add(row);
        }
        table.bulkInsert(rows);
        database.executeQuery("DELETE FROM VSEL WHERE ID = 3", null);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
        if (originalFlag == null) {
            System.clearProperty(ConfigLoader.EXECUTOR_VECTORIZED_ENABLED);
        } else {
            System.setProperty(ConfigLoader.EXECUTOR_VECTORIZED_ENABLED, originalFlag);
        }
    }

    @Test
    void vectorizedWhereMatchesRowBasedResults() {
        String sql = "SELECT ID, VAL, NAME FROM VSEL WHERE VAL > 5";
        List<Map<String, Object>> vectorized = select(sql);
        assertFalse(vectorized.isEmpty());

        System.setProperty(ConfigLoader.EXECUTOR_VECTORIZED_ENABLED, "false");
        List<Map<String, Object>> rowBased = select(sql);

        assertEquals(rowBased, vectorized);
        assertEquals(2490, vectorized.size());
    }

    @Test
    void vectorizedScanWithoutWhereMatchesRowBasedResults() {
        String sql = "SELECT ID, NAME FROM VSEL";
        List<Map<String, Object>> vectorized = select(sql);

        System.setProperty(ConfigLoader.EXECUTOR_VECTORIZED_ENABLED, "false");
        List<Map<String, Object>> rowBased = select(sql);

        assertEquals(rowBased, vectorized);
        assertEquals(2499, vectorized.size());
    }

    @Test
    void unsupportedPredicateFallsBackToRowBasedExecution() {
        String sql = "SELECT ID FROM VSEL WHERE ID IN (1, 2, 3)";
        List<Map<String, Object>> vectorized = select(sql);

        System.setProperty(ConfigLoader.EXECUTOR_VECTORIZED_ENABLED, "false");
        List<Map<String, Object>> rowBased = select(sql);

        assertEquals(rowBased, vectorized);
        assertEquals(2, vectorized.size());
    }

    @Test
    void explainReportsTheVectorizedPathOnlyWhenEnabled() {
        String sql = "EXPLAIN SELECT ID FROM VSEL WHERE VAL > 5";
        String enabled = (String) database.executeQuery(sql, null);
        assertTrue(enabled.contains("Vectorized: enabled (batch=1024)"), enabled);

        System.setProperty(ConfigLoader.EXECUTOR_VECTORIZED_ENABLED, "false");
        String disabled = (String) database.executeQuery(sql, null);
        assertFalse(disabled.contains("Vectorized: enabled"), disabled);
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> select(String sql) {
        return (List<Map<String, Object>>) database.executeQuery(sql, null);
    }
}
