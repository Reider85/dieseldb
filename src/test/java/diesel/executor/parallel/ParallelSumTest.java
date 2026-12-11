package diesel.executor.parallel;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import diesel.ConfigLoader;
import diesel.Database;
import diesel.optimizer.ParallelCostModel;
import java.nio.file.Path;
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
@ResourceLock(ConfigLoader.PARALLEL_ADAPTIVE_CARDINALITY_THRESHOLD)
@ResourceLock(ParallelCostModel.PARALLEL_SETUP_COST)
@ResourceLock(ParallelCostModel.PARALLEL_TUPLE_COST)
class ParallelSumTest {

    @TempDir
    Path tempDir;

    private Database database;
    private String originalAggregation;
    private String originalScan;
    private String originalWorkers;
    private String originalMode;
    private String originalThreshold;
    private String originalSetupCost;
    private String originalTupleCost;

    @BeforeEach
    void setUp() {
        originalAggregation = System.getProperty(ConfigLoader.PARALLEL_AGGREGATION_ENABLED);
        originalScan = System.getProperty(ConfigLoader.PARALLEL_SCAN_ENABLED);
        originalWorkers = System.getProperty(ConfigLoader.MAX_PARALLEL_WORKERS);
        originalMode = System.getProperty(ConfigLoader.EXECUTOR_MODE);
        originalThreshold = System.getProperty(ConfigLoader.PARALLEL_ADAPTIVE_CARDINALITY_THRESHOLD);
        originalSetupCost = System.getProperty(ParallelCostModel.PARALLEL_SETUP_COST);
        originalTupleCost = System.getProperty(ParallelCostModel.PARALLEL_TUPLE_COST);
        System.setProperty(ConfigLoader.EXECUTOR_MODE, "row");
        System.setProperty(ConfigLoader.PARALLEL_AGGREGATION_ENABLED, "true");
        System.setProperty(ConfigLoader.PARALLEL_SCAN_ENABLED, "false");
        System.setProperty(ConfigLoader.MAX_PARALLEL_WORKERS, "4");
        System.setProperty(ConfigLoader.PARALLEL_ADAPTIVE_CARDINALITY_THRESHOLD, "1");
        System.setProperty(ParallelCostModel.PARALLEL_SETUP_COST, "0");
        System.setProperty(ParallelCostModel.PARALLEL_TUPLE_COST, "0");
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
        ParallelAggregationTestData.restore(ConfigLoader.PARALLEL_ADAPTIVE_CARDINALITY_THRESHOLD, originalThreshold);
        ParallelAggregationTestData.restore(ParallelCostModel.PARALLEL_SETUP_COST, originalSetupCost);
        ParallelAggregationTestData.restore(ParallelCostModel.PARALLEL_TUPLE_COST, originalTupleCost);
    }

    @Test
    void sumMatchesSequentialResult() {
        String sql = "SELECT SUM(VAL) FROM PAGG";
        Object parallel = database.executeQuery(sql, null);
        System.setProperty(ConfigLoader.PARALLEL_AGGREGATION_ENABLED, "false");
        try {
            assertEquals(database.executeQuery(sql, null), parallel);
        } finally {
            System.setProperty(ConfigLoader.PARALLEL_AGGREGATION_ENABLED, "true");
        }
    }

    @Test
    void allScalarAggregatesMatchSequentialResult() {
        String sql = "SELECT SUM(VAL), COUNT(*), MIN(VAL), MAX(VAL) FROM PAGG";
        Object parallel = database.executeQuery(sql, null);
        System.setProperty(ConfigLoader.PARALLEL_AGGREGATION_ENABLED, "false");
        try {
            assertEquals(database.executeQuery(sql, null), parallel);
        } finally {
            System.setProperty(ConfigLoader.PARALLEL_AGGREGATION_ENABLED, "true");
        }
    }

    @Test
    void explainReportsParallelAggregateOnlyWhenEnabled() {
        String sql = "EXPLAIN SELECT SUM(VAL) FROM PAGG";
        String enabled = (String) database.executeQuery(sql, null);
        assertTrue(enabled.contains("Parallel Aggregate PAGG (workers=4, ranges=4)"), enabled);

        System.setProperty(ConfigLoader.PARALLEL_AGGREGATION_ENABLED, "false");
        try {
            String disabled = (String) database.executeQuery(sql, null);
            assertTrue(!disabled.contains("Parallel Aggregate"), disabled);
        } finally {
            System.setProperty(ConfigLoader.PARALLEL_AGGREGATION_ENABLED, "true");
        }
    }
}
