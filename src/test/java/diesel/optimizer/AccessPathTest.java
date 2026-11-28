package diesel.optimizer;

import diesel.Database;
import diesel.Table;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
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
class AccessPathTest {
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

    private Table createTable(String name) {
        Map<String, Class<?>> types = new HashMap<>();
        types.put("ID", Long.class);
        types.put("NAME", String.class);
        database.createTable(name, List.of("ID", "NAME"), types, null);
        return database.getTable(name);
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> query(String sql) {
        return (List<Map<String, Object>>) database.executeQuery(sql, null);
    }

    @Test
    void uniqueIndexEqualityUsesIndexOnlyScan() {
        Table table = createTable("PATH_UNIQUE");
        List<Map<String, Object>> rows = new ArrayList<>();
        for (int i = 1; i <= 1000; i++) {
            rows.add(Map.of("ID", (long) i, "NAME", "N" + i));
        }
        table.bulkInsert(rows);
        table.createUniqueIndex("ID");
        database.executeQuery("ANALYZE TABLE PATH_UNIQUE", null);

        String plan = (String) database.executeQuery(
                "EXPLAIN SELECT ID FROM PATH_UNIQUE WHERE ID = 5", null);
        assertTrue(plan.contains("Access path: INDEX_ONLY_SCAN (ID)"), plan);

        AccessPath path = CostEstimator.fromConfig().choosePath(table,
                List.of(ColumnFilter.equality("ID", 5)), Set.of("ID"));
        assertEquals(AccessPath.Type.INDEX_ONLY_SCAN, path.getType());
        assertTrue(path.getIoCost() < path.getTotalCost());

        List<Map<String, Object>> result = query("SELECT ID FROM PATH_UNIQUE WHERE ID = 5");
        assertEquals(1, result.size());
        assertEquals(5L, result.get(0).get("ID"));

        String analyzed = (String) database.executeQuery(
                "EXPLAIN ANALYZE SELECT ID FROM PATH_UNIQUE WHERE ID = 5", null);
        assertTrue(analyzed.contains("index-only scans: 1"), analyzed);
    }

    @Test
    void coveringIndexUsesIndexOnlyScan() {
        Table table = createTable("PATH_COVER");
        List<Map<String, Object>> rows = new ArrayList<>();
        for (int i = 1; i <= 1000; i++) {
            rows.add(Map.of("ID", (long) i, "NAME", "N" + i));
        }
        table.bulkInsert(rows);
        table.createCoveringBTreeIndex("ID", List.of("NAME"));
        database.executeQuery("ANALYZE TABLE PATH_COVER", null);

        String plan = (String) database.executeQuery(
                "EXPLAIN SELECT ID, NAME FROM PATH_COVER WHERE ID = 7", null);
        assertTrue(plan.contains("Access path: INDEX_ONLY_SCAN (ID)"), plan);
        List<Map<String, Object>> result = query("SELECT ID, NAME FROM PATH_COVER WHERE ID = 7");
        assertEquals(1, result.size());
        assertEquals("N7", result.get(0).get("NAME"));
    }
}
