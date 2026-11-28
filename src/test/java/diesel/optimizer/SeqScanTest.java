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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("query-full")
class SeqScanTest {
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
        types.put("CATEGORY", String.class);
        database.createTable(name, List.of("ID", "CATEGORY"), types, null);
        return database.getTable(name);
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> query(String sql) {
        return (List<Map<String, Object>>) database.executeQuery(sql, null);
    }

    @Test
    void unindexedColumnWithOnePercentSelectivityUsesSeqScan() {
        Table table = createTable("SEQ_SELECTIVITY");
        List<Map<String, Object>> rows = new ArrayList<>();
        for (int i = 1; i <= 1000; i++) {
            rows.add(Map.of("ID", (long) i, "CATEGORY", i <= 10 ? "X" : "Y"));
        }
        table.bulkInsert(rows);
        database.executeQuery("ANALYZE TABLE SEQ_SELECTIVITY", null);

        ColumnStatistics categoryStats = table.getColumnStatistics().get("CATEGORY");
        assertEquals(0.01, new CostEstimator().estimateSelectivity(
                categoryStats, ColumnFilter.equality("CATEGORY", "X"), 1000), 1e-9);

        String plan = (String) database.executeQuery(
                "EXPLAIN SELECT ID FROM SEQ_SELECTIVITY WHERE CATEGORY = 'X'", null);
        assertTrue(plan.contains("Access path: SEQ_SCAN"), plan);
        assertTrue(plan.contains("Index: none (full scan)"), plan);

        AccessPath chosen = CostEstimator.fromConfig().choosePath(table,
                List.of(ColumnFilter.equality("CATEGORY", "X")), Set.of("ID"));
        assertEquals(AccessPath.Type.SEQ_SCAN, chosen.getType());

        assertEquals(10, query("SELECT ID FROM SEQ_SELECTIVITY WHERE CATEGORY = 'X'").size());
        assertFalse(table.hasIndexOn("CATEGORY"));
    }
}
