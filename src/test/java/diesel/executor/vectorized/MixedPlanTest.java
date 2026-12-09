package diesel.executor.vectorized;

import static org.junit.jupiter.api.Assertions.assertEquals;

import diesel.ConfigLoader;
import diesel.Database;
import diesel.Table;
import diesel.executor.RowBatchAdapter;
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

/** Row-based scan feeding the vectorized aggregate through RowBatchAdapter. */
@Tag("query")
@ResourceLock(ConfigLoader.EXECUTOR_MODE)
class MixedPlanTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE VMIX (ID INTEGER, VAL INTEGER)", null);
        Table table = database.getTable("VMIX");
        List<Map<String, Object>> rows = new ArrayList<>(2500);
        for (int i = 1; i <= 2500; i++) {
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("ID", i);
            row.put("VAL", i % 50);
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
    }

    @Test
    void rowScanFeedsVectorizedAggregateThroughAdapter() {
        List<Map<String, Object>> scanned = new ArrayList<>();
        for (Map<String, Object> row : database.getTable("VMIX").getLiveRows()) {
            if (((Number) row.get("VAL")).intValue() > 5) {
                scanned.add(row);
            }
        }

        List<Batch> batches = RowBatchAdapter.toBatches(scanned, List.of("ID", "VAL"),
                Map.of("ID", int.class, "VAL", int.class), 512);
        Batch result = new VectorizedAggregate(List.of(
                new VectorizedAggregate.Spec("SUM", "VAL", "s"),
                new VectorizedAggregate.Spec("COUNT", null, "c")))
                .apply(batches.iterator());
        List<Map<String, Object>> adapted = RowBatchAdapter.toRows(result);

        long expectedSum = 0L;
        int expectedCount = 0;
        for (Map<String, Object> row : scanned) {
            expectedSum += ((Number) row.get("VAL")).longValue();
            expectedCount++;
        }
        assertEquals(1, adapted.size());
        assertEquals(expectedSum, adapted.get(0).get("s"));
        assertEquals((long) expectedCount, adapted.get(0).get("c"));
    }

    @Test
    void mixedPlanMatchesSqlLevelRowExecution() {
        String sql = "SELECT SUM(VAL) AS s, COUNT(*) AS c FROM VMIX WHERE VAL > 5";
        List<Map<String, Object>> rowBased = select(sql);
        String originalMode = System.getProperty(ConfigLoader.EXECUTOR_MODE);
        System.setProperty(ConfigLoader.EXECUTOR_MODE, "vectorized");
        try {
            assertEquals(rowBased, select(sql));
        } finally {
            if (originalMode == null) {
                System.clearProperty(ConfigLoader.EXECUTOR_MODE);
            } else {
                System.setProperty(ConfigLoader.EXECUTOR_MODE, originalMode);
            }
        }
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> select(String sql) {
        return (List<Map<String, Object>>) database.executeQuery(sql, null);
    }
}
