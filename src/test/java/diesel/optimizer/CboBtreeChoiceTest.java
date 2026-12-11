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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("query-full")
class CboBtreeChoiceTest {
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

    private Table createTable(String name, boolean bitmap) {
        Map<String, Class<?>> types = new HashMap<>();
        types.put("ID", Long.class);
        types.put("CODE", Long.class);
        database.createTable(name, List.of("ID", "CODE"), types, null);
        Table table = database.getTable(name);
        List<Map<String, Object>> rows = new ArrayList<>(10_000);
        for (int i = 0; i < 10_000; i++) {
            rows.add(Map.of("ID", (long) i, "CODE", (long) i));
        }
        table.bulkInsert(rows);
        if (bitmap) {
            table.createBitmapIndex("CODE");
        } else {
            table.createBTreeIndex("CODE");
        }
        database.executeQuery("ANALYZE TABLE " + name, null);
        return table;
    }

    @Test
    @Timeout(180)
    void highCardinalityChoosesBtreeScan() {
        createTable("CBO_BTREE_CHOICE", false);
        String plan = (String) database.executeQuery(
                "EXPLAIN SELECT ID FROM CBO_BTREE_CHOICE WHERE CODE = 1234", null);
        assertTrue(plan.contains("Access path: INDEX_SCAN (CODE)"), plan);
        assertFalse(plan.contains("BITMAP_SCAN"), plan);

        AccessPath chosen = CostEstimator.fromConfig().choosePath(database.getTable("CBO_BTREE_CHOICE"),
                List.of(ColumnFilter.equality("CODE", 1234L)), Set.of("ID"));
        assertEquals(AccessPath.Type.INDEX_SCAN, chosen.getType());
    }

    @Test
    @Timeout(180)
    void highCardinalityBitmapIndexIsRejectedByGate() {
        Table table = createTable("CBO_HIGH_BITMAP", true);
        assertEquals(10_000, table.bitmapDistinctValueCount("CODE"));
        AccessPath chosen = CostEstimator.fromConfig().choosePath(table,
                List.of(ColumnFilter.equality("CODE", 1234L)), Set.of("ID"));
        assertFalse(chosen.getType() == AccessPath.Type.BITMAP_SCAN,
                "high-cardinality bitmap index must not produce a bitmap path: " + chosen);
    }
}
