package diesel.executor.parallel;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import diesel.ConfigLoader;
import diesel.Database;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.ResourceLock;

@Tag("query")
@ResourceLock(ConfigLoader.PARALLEL_AGGREGATION_ENABLED)
@ResourceLock(ConfigLoader.PARALLEL_SCAN_ENABLED)
@ResourceLock(ConfigLoader.MAX_PARALLEL_WORKERS)
@ResourceLock(ConfigLoader.EXECUTOR_MODE)
class ParallelAvgTest {

    @TempDir
    Path tempDir;

    private Database database;
    private String originalAggregation;
    private String originalScan;
    private String originalWorkers;
    private String originalMode;

    @BeforeEach
    void setUp() {
        originalAggregation = System.getProperty(ConfigLoader.PARALLEL_AGGREGATION_ENABLED);
        originalScan = System.getProperty(ConfigLoader.PARALLEL_SCAN_ENABLED);
        originalWorkers = System.getProperty(ConfigLoader.MAX_PARALLEL_WORKERS);
        originalMode = System.getProperty(ConfigLoader.EXECUTOR_MODE);
        System.setProperty(ConfigLoader.EXECUTOR_MODE, "row");
        System.setProperty(ConfigLoader.PARALLEL_AGGREGATION_ENABLED, "true");
        System.setProperty(ConfigLoader.PARALLEL_SCAN_ENABLED, "false");
        System.setProperty(ConfigLoader.MAX_PARALLEL_WORKERS, "4");
        database = new Database(tempDir.toString());
        database.executeQuery(ParallelAggregationTestData.CREATE, null);
        ParallelAggregationTestData.seed(database);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
        ParallelAggregationTestData.restore(ConfigLoader.PARALLEL_AGGREGATION_ENABLED, originalAggregation);
        ParallelAggregationTestData.restore(ConfigLoader.PARALLEL_SCAN_ENABLED, originalScan);
        ParallelAggregationTestData.restore(ConfigLoader.MAX_PARALLEL_WORKERS, originalWorkers);
        ParallelAggregationTestData.restore(ConfigLoader.EXECUTOR_MODE, originalMode);
    }

    @Test
    @SuppressWarnings("unchecked")
    void avgEqualsSumOverCountAfterMerge() {
        List<Map<String, Object>> rows = (List<Map<String, Object>>) database.executeQuery(
                "SELECT AVG(VAL), SUM(VAL), COUNT(VAL) FROM PAGG", null);
        assertEquals(1, rows.size());
        Map<String, Object> row = rows.get(0);
        Object avg = row.get("AVG(VAL)");
        assertNotNull(avg);
        Number sum = (Number) row.get("SUM(VAL)");
        Number count = (Number) row.get("COUNT(VAL)");
        assertEquals(sum.doubleValue() / count.longValue(), ((Number) avg).doubleValue(), 1e-9);
    }

    @Test
    void avgMatchesSequentialResult() {
        String sql = "SELECT AVG(VAL), AVG(ID) FROM PAGG";
        Object parallel = database.executeQuery(sql, null);
        System.setProperty(ConfigLoader.PARALLEL_AGGREGATION_ENABLED, "false");
        try {
            assertEquals(database.executeQuery(sql, null), parallel);
        } finally {
            System.setProperty(ConfigLoader.PARALLEL_AGGREGATION_ENABLED, "true");
        }
    }
}
