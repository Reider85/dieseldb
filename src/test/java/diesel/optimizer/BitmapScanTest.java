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
class BitmapScanTest {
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

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> query(String sql) {
        return (List<Map<String, Object>>) database.executeQuery(sql, null);
    }

    @Test
    @Timeout(180)
    void mediumSelectivityUsesBitmapScan() {
        Map<String, Class<?>> types = new HashMap<>();
        types.put("ID", Long.class);
        types.put("CATEGORY", String.class);
        database.createTable("BITMAP_SELECTIVITY", List.of("ID", "CATEGORY"), types, null);
        Table table = database.getTable("BITMAP_SELECTIVITY");
        List<Map<String, Object>> rows = new ArrayList<>(10_000);
        for (int i = 0; i < 10_000; i++) {
            rows.add(Map.of("ID", (long) i, "CATEGORY", i < 500 ? "X" : "Y"));
        }
        table.bulkInsert(rows);
        table.createBitmapIndex("CATEGORY");
        database.executeQuery("ANALYZE TABLE BITMAP_SELECTIVITY", null);

        String plan = (String) database.executeQuery(
                "EXPLAIN SELECT ID FROM BITMAP_SELECTIVITY WHERE CATEGORY = 'X'", null);
        assertTrue(plan.contains("Access path: BITMAP_SCAN (CATEGORY)"), plan);

        AccessPath chosen = CostEstimator.fromConfig().choosePath(table,
                List.of(ColumnFilter.equality("CATEGORY", "X")), Set.of("ID"));
        assertEquals(AccessPath.Type.BITMAP_SCAN, chosen.getType());
        assertEquals(500, chosen.getEstimatedRows());

        assertEquals(500, query("SELECT ID FROM BITMAP_SELECTIVITY WHERE CATEGORY = 'X'").size());
    }
}
