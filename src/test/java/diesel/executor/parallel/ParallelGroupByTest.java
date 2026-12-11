package diesel.executor.parallel;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import diesel.ConfigLoader;
import diesel.Database;
import diesel.optimizer.ParallelCostModel;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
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
class ParallelGroupByTest {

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
    @SuppressWarnings("unchecked")
    void groupByMatchesSequentialWithoutDuplicates() {
        String sql = "SELECT GRP, SUM(VAL), COUNT(*) FROM PAGG GROUP BY GRP";
        List<Map<String, Object>> parallel = (List<Map<String, Object>>) database.executeQuery(sql, null);
        assertEquals(8, parallel.size());
        Set<Object> groups = new HashSet<>();
        for (Map<String, Object> row : parallel) {
            groups.add(row.get("GRP"));
        }
        assertEquals(8, groups.size());
        System.setProperty(ConfigLoader.PARALLEL_AGGREGATION_ENABLED, "false");
        try {
            assertEquals(database.executeQuery(sql, null), parallel);
        } finally {
            System.setProperty(ConfigLoader.PARALLEL_AGGREGATION_ENABLED, "true");
        }
    }

    @Test
    void groupByWithAliasesAndAllAggregatesMatchesSequential() {
        String sql = "SELECT GRP, SUM(VAL) AS TOTAL, COUNT(VAL) AS CNT, MIN(VAL), MAX(VAL), AVG(VAL) "
                + "FROM PAGG GROUP BY GRP";
        Object parallel = database.executeQuery(sql, null);
        System.setProperty(ConfigLoader.PARALLEL_AGGREGATION_ENABLED, "false");
        try {
            assertEquals(database.executeQuery(sql, null), parallel);
        } finally {
            System.setProperty(ConfigLoader.PARALLEL_AGGREGATION_ENABLED, "true");
        }
    }

    @Test
    void whereGroupByFallsBackToSequentialPath() {
        String sql = "SELECT GRP, SUM(VAL) FROM PAGG WHERE VAL > 5 GROUP BY GRP";
        String plan = (String) database.executeQuery("EXPLAIN " + sql, null);
        assertFalse(plan.contains("Parallel Aggregate"), plan);
        Object parallel = database.executeQuery(sql, null);
        System.setProperty(ConfigLoader.PARALLEL_AGGREGATION_ENABLED, "false");
        try {
            assertEquals(database.executeQuery(sql, null), parallel);
        } finally {
            System.setProperty(ConfigLoader.PARALLEL_AGGREGATION_ENABLED, "true");
        }
        assertTrue(plan.contains("Execution Plan"), plan);
    }
}
