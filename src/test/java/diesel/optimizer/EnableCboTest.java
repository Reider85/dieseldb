package diesel.optimizer;

import diesel.Database;
import diesel.Table;
import diesel.cache.QueryResultCache;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.api.parallel.ResourceLock;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("query-full")
@Isolated
@ResourceLock("enable_cbo")
class EnableCboTest {
    @TempDir
    Path tempDir;
    private Database database;
    private String originalFlag;
    private String previousResultCacheEnabled;

    @BeforeEach
    void setUp() {
        originalFlag = System.getProperty("enable_cbo");
        System.setProperty("enable_cbo", "true");
        // Plan-cache assertions here must see the planner on repeated SELECTs;
        // disable the SELECT result cache (prompt4 #154) for this class.
        previousResultCacheEnabled = System.getProperty(QueryResultCache.ENABLED_KEY);
        System.setProperty(QueryResultCache.ENABLED_KEY, "false");
        database = new Database(tempDir.toString());
        Map<String, Class<?>> types = new HashMap<>();
        types.put("ID", Long.class);
        types.put("NAME", String.class);
        database.createTable("CBO_T", List.of("ID", "NAME"), types, null);
        Table table = database.getTable("CBO_T");
        List<Map<String, Object>> rows = new ArrayList<>();
        for (int i = 1; i <= 500; i++) {
            rows.add(Map.of("ID", (long) i, "NAME", "N" + i));
        }
        table.bulkInsert(rows);
        table.createUniqueIndex("ID");
        database.executeQuery("ANALYZE TABLE CBO_T", null);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
        if (originalFlag == null) {
            System.clearProperty("enable_cbo");
        } else {
            System.setProperty("enable_cbo", originalFlag);
        }
        if (previousResultCacheEnabled == null) {
            System.clearProperty(QueryResultCache.ENABLED_KEY);
        } else {
            System.setProperty(QueryResultCache.ENABLED_KEY, previousResultCacheEnabled);
        }
    }

    private String explain(String sql) {
        return (String) database.executeQuery(sql, null);
    }

    @Test
    void disabledCboFallsBackToRuleBasedPlan() {
        String enabled = explain("EXPLAIN VERBOSE SELECT ID FROM CBO_T WHERE ID = 5");
        assertTrue(enabled.contains("CBO: enabled"), enabled);
        assertTrue(enabled.contains("Access path: INDEX_ONLY_SCAN (ID)"), enabled);

        System.setProperty("enable_cbo", "false");
        String disabled = explain("EXPLAIN VERBOSE SELECT ID FROM CBO_T WHERE ID = 5");
        assertTrue(disabled.contains("CBO: disabled (rule-based fallback)"), disabled);
        assertFalse(disabled.contains("Access path:"), disabled);
    }

    @Test
    void disabledCboDoesNotPopulateThePlanCache() {
        System.setProperty("enable_cbo", "false");
        long missesBefore = database.getPlanCache().getMissCount();
        database.executeQuery("SELECT ID FROM CBO_T WHERE ID = 7", null);
        assertEquals(missesBefore, database.getPlanCache().getMissCount());
        String plan = explain("EXPLAIN VERBOSE SELECT ID FROM CBO_T WHERE ID = 7");
        assertTrue(plan.contains("Cost breakdown: n/a"), plan);
    }

    @Test
    void reEnablingCboRestoresCostBasedPaths() {
        System.setProperty("enable_cbo", "false");
        assertFalse(explain("EXPLAIN VERBOSE SELECT ID FROM CBO_T WHERE ID = 9").contains("Access path:"));
        System.setProperty("enable_cbo", "true");
        String reenabled = explain("EXPLAIN VERBOSE SELECT ID FROM CBO_T WHERE ID = 9");
        assertTrue(reenabled.contains("Access path: INDEX_ONLY_SCAN (ID)"), reenabled);
        assertTrue(reenabled.contains("Cost breakdown: io="), reenabled);
    }
}
