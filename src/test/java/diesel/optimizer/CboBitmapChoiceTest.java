package diesel.optimizer;

import diesel.ConfigLoader;
import diesel.Database;
import diesel.Table;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.parallel.ResourceLock;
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
@ResourceLock(ConfigLoader.BITMAP_CARDINALITY_THRESHOLD)
class CboBitmapChoiceTest {
    @TempDir
    Path tempDir;
    private Database database;
    private Table table;
    private String originalThreshold;

    @BeforeEach
    void setUp() {
        originalThreshold = System.getProperty(ConfigLoader.BITMAP_CARDINALITY_THRESHOLD);
        database = new Database(tempDir.toString());
        Map<String, Class<?>> types = new HashMap<>();
        types.put("ID", Long.class);
        types.put("STATUS", String.class);
        database.createTable("CBO_BITMAP_CHOICE", List.of("ID", "STATUS"), types, null);
        table = database.getTable("CBO_BITMAP_CHOICE");
        List<Map<String, Object>> rows = new ArrayList<>(5_000);
        for (int i = 0; i < 5_000; i++) {
            rows.add(Map.of("ID", (long) i, "STATUS", "S" + (i % 10)));
        }
        table.bulkInsert(rows);
        table.createBitmapIndex("STATUS");
        database.executeQuery("ANALYZE TABLE CBO_BITMAP_CHOICE", null);
    }

    @AfterEach
    void tearDown() {
        if (originalThreshold == null) {
            System.clearProperty(ConfigLoader.BITMAP_CARDINALITY_THRESHOLD);
        } else {
            System.setProperty(ConfigLoader.BITMAP_CARDINALITY_THRESHOLD, originalThreshold);
        }
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    @Timeout(180)
    void lowCardinalityChoosesBitmapScan() {
        String plan = (String) database.executeQuery(
                "EXPLAIN SELECT ID FROM CBO_BITMAP_CHOICE WHERE STATUS = 'S3'", null);
        assertTrue(plan.contains("Access path: BITMAP_SCAN (STATUS)"), plan);

        AccessPath chosen = CostEstimator.fromConfig().choosePath(table,
                List.of(ColumnFilter.equality("STATUS", "S3")), Set.of("ID"));
        assertEquals(AccessPath.Type.BITMAP_SCAN, chosen.getType());
        assertEquals(500, chosen.getEstimatedRows());

        @SuppressWarnings("unchecked")
        List<Map<String, Object>> result = (List<Map<String, Object>>) database.executeQuery(
                "SELECT ID FROM CBO_BITMAP_CHOICE WHERE STATUS = 'S3'", null);
        assertEquals(500, result.size());
    }

    @Test
    @Timeout(180)
    void thresholdIsConfigurable() {
        assertEquals(10, table.bitmapDistinctValueCount("STATUS"));
        System.setProperty(ConfigLoader.BITMAP_CARDINALITY_THRESHOLD, "5");
        try {
            AccessPath chosen = CostEstimator.fromConfig().choosePath(table,
                    List.of(ColumnFilter.equality("STATUS", "S3")), Set.of("ID"));
            assertFalse(chosen.getType() == AccessPath.Type.BITMAP_SCAN,
                    "threshold below the distinct count must reject the bitmap path: " + chosen);
        } finally {
            if (originalThreshold == null) {
                System.clearProperty(ConfigLoader.BITMAP_CARDINALITY_THRESHOLD);
            } else {
                System.setProperty(ConfigLoader.BITMAP_CARDINALITY_THRESHOLD, originalThreshold);
            }
        }
    }
}
