package diesel.optimizer;

import diesel.Database;
import diesel.Table;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("query-full")
class CombinedIndexTest {
    private static final String COMBINED_PLAN = "BITMAP_SCAN (STATUS) + INDEX_SCAN (CUST_ID)";

    @TempDir
    Path tempDir;
    private Database database;
    private Table table;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        Map<String, Class<?>> types = new HashMap<>();
        types.put("ID", Long.class);
        types.put("STATUS", String.class);
        types.put("CUST_ID", Long.class);
        database.createTable("CBO_COMBINED", List.of("ID", "STATUS", "CUST_ID"), types, null);
        table = database.getTable("CBO_COMBINED");
        List<Map<String, Object>> rows = new ArrayList<>(5_000);
        for (int i = 0; i < 5_000; i++) {
            rows.add(Map.of("ID", (long) i, "STATUS", "S" + (i % 10), "CUST_ID", (long) (i % 500)));
        }
        table.bulkInsert(rows);
        table.createBitmapIndex("STATUS");
        table.createBTreeIndex("CUST_ID");
        database.executeQuery("ANALYZE TABLE CBO_COMBINED", null);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    @Timeout(180)
    void bitmapAndBtreeAreCombinedIntoOnePlan() {
        String plan = (String) database.executeQuery(
                "EXPLAIN SELECT ID FROM CBO_COMBINED WHERE STATUS = 'S4' AND CUST_ID = 234", null);
        assertTrue(plan.contains("Access path: " + COMBINED_PLAN), plan);

        AccessPath chosen = CostEstimator.fromConfig().choosePath(table, List.of(
                ColumnFilter.equality("STATUS", "S4"), ColumnFilter.equality("CUST_ID", 234L)), Set.of("ID"));
        assertEquals(AccessPath.Type.BITMAP_SCAN, chosen.getType());
        assertEquals(List.of("STATUS"), chosen.getColumns());
        assertEquals(List.of("CUST_ID"), ((BitmapScanPath) chosen).getLookupColumns());

        @SuppressWarnings("unchecked")
        List<Map<String, Object>> result = (List<Map<String, Object>>) database.executeQuery(
                "SELECT ID FROM CBO_COMBINED WHERE STATUS = 'S4' AND CUST_ID = 234", null);
        assertEquals(10, result.size());
        for (Map<String, Object> row : result) {
            assertEquals(234L, ((Number) row.get("ID")).longValue() % 500);
        }
    }
}
