package diesel;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.ResourceLock;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("query")
@ResourceLock("enable_cbo")
class CboDecisionTest {

    @TempDir
    Path tempDir;

    private Database database;
    private String originalCbo;
    private String originalThreshold;

    @BeforeEach
    void setUp() {
        originalCbo = System.getProperty("enable_cbo");
        originalThreshold = System.getProperty("cte.materialization.inline.max.cost");
        System.setProperty("enable_cbo", "true");
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE CTE_SRC (id LONG PRIMARY KEY, val LONG)", null);
        database.executeQuery("INSERT INTO CTE_SRC (id, val) VALUES (1, 10)", null);
        database.executeQuery("INSERT INTO CTE_SRC (id, val) VALUES (2, 20)", null);
        database.executeQuery("INSERT INTO CTE_SRC (id, val) VALUES (3, 30)", null);
        database.executeQuery("INSERT INTO CTE_SRC (id, val) VALUES (4, 40)", null);
        database.executeQuery("INSERT INTO CTE_SRC (id, val) VALUES (5, 50)", null);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
        restore("enable_cbo", originalCbo);
        restore("cte.materialization.inline.max.cost", originalThreshold);
    }

    private static void restore(String key, String original) {
        if (original == null) {
            System.clearProperty(key);
        } else {
            System.setProperty(key, original);
        }
    }

    @Test
    void cboAutoWithSingleReference() {
        List<Map<String, Object>> rows = select(
                "WITH vals AS (SELECT id, val FROM CTE_SRC WHERE val > 15) " +
                        "SELECT id, val FROM vals");
        assertEquals(4, rows.size());
    }

    @Test
    void cboAutoWithMultipleReferences() {
        List<Map<String, Object>> rows = select(
                "WITH vals AS (SELECT id, val FROM CTE_SRC) " +
                        "SELECT id FROM vals WHERE id IN (SELECT id FROM vals WHERE val >= 20)");
        assertTrue(rows.size() >= 3, "multiple references should return rows: " + rows.size());
    }

    @Test
    void cboAutoWithHighCostThresholdForcesInline() {
        System.setProperty("cte.materialization.inline.max.cost", "1000000.0");
        String plan = explain(
                "WITH expensive_vals AS (SELECT id, val FROM CTE_SRC) " +
                        "SELECT id, val FROM expensive_vals WHERE val > 0");
        assertTrue(plan.contains("INLINE"), "high threshold should inline: " + plan);
    }

    @Test
    void cboAutoWithLowCostThresholdForcesMaterialized() {
        System.setProperty("cte.materialization.inline.max.cost", "0.0");
        String plan = explain(
                "WITH expensive_vals AS (SELECT id, val FROM CTE_SRC) " +
                        "SELECT id, val FROM expensive_vals WHERE val > 0");
        assertTrue(plan.contains("MATERIALIZED"), "low threshold should materialize: " + plan);
    }

    @Test
    void cboDisabledDefaultsToMaterialized() {
        System.setProperty("enable_cbo", "false");
        String plan = explain(
                "WITH vals AS (SELECT id, val FROM CTE_SRC) " +
                        "SELECT id, val FROM vals");
        assertTrue(plan.contains("MATERIALIZED"), "disabled CBO should materialize: " + plan);
    }

    @Test
    void cboDecisionShownInExplain() {
        String plan = explain(
                "WITH vals AS (SELECT id, val FROM CTE_SRC) " +
                        "SELECT id, val FROM vals");
        assertTrue(plan.contains("CTE materialization decisions:"), plan);
        assertTrue(plan.contains("estimatedCost="), "plan must show cost: " + plan);
        assertTrue(plan.contains("reason="), "plan must show reason: " + plan);
    }

    @Test
    void cboDecisionWithFilteredCte() {
        List<Map<String, Object>> rows = select(
                "WITH filtered AS (SELECT id, val FROM CTE_SRC WHERE val > 20) " +
                        "SELECT id, val FROM filtered");
        assertEquals(3, rows.size());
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