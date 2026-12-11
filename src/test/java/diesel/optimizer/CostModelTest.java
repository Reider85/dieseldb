package diesel.optimizer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import diesel.ConfigLoader;
import diesel.Database;
import diesel.Table;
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

@Tag("query")
@ResourceLock(ParallelCostModel.PARALLEL_SETUP_COST)
@ResourceLock(ParallelCostModel.PARALLEL_TUPLE_COST)
@ResourceLock(ConfigLoader.PARALLEL_ADAPTIVE_CARDINALITY_THRESHOLD)
@ResourceLock(ConfigLoader.PARALLEL_SCAN_ENABLED)
class CostModelTest {

    @TempDir
    Path tempDir;

    private Database database;
    private Map<String, String> original;

    @BeforeEach
    void setUp() {
        original = new LinkedHashMap<>();
        save(ParallelCostModel.PARALLEL_SETUP_COST, "0");
        save(ParallelCostModel.PARALLEL_TUPLE_COST, "0");
        save(ConfigLoader.PARALLEL_ADAPTIVE_CARDINALITY_THRESHOLD, "100000");
        save(ConfigLoader.PARALLEL_SCAN_ENABLED, "true");
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE CM_BIG (ID INTEGER, VAL DOUBLE)", null);
        database.executeQuery("CREATE TABLE CM_SMALL (ID INTEGER, VAL DOUBLE)", null);
        seed(database.getTable("CM_BIG"), 5_000);
        seed(database.getTable("CM_SMALL"), 100);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
        original.forEach(CostModelTest::restore);
    }

    @Test
    void cardinalityBelowThresholdForcesSequential() {
        ParallelCostModel.Decision decision = choose("CM_SMALL");
        assertTrue(decision.sequential());
        assertEquals(100L, decision.rows());
        assertEquals(100_000L, decision.threshold());
    }

    @Test
    void lowerCostChoosesParallelWithTheRequestedWorkers() {
        System.setProperty(ConfigLoader.PARALLEL_ADAPTIVE_CARDINALITY_THRESHOLD, "1");
        ParallelCostModel.Decision decision = choose("CM_BIG");
        assertTrue(decision.parallel());
        assertEquals(4, decision.workers());
        assertTrue(decision.parallelCost() < decision.sequentialCost());
    }

    @Test
    void highSetupCostForcesSequentialEvenAboveThreshold() {
        System.setProperty(ConfigLoader.PARALLEL_ADAPTIVE_CARDINALITY_THRESHOLD, "1");
        System.setProperty(ParallelCostModel.PARALLEL_SETUP_COST, "1000000000");
        ParallelCostModel.Decision decision = choose("CM_BIG");
        assertTrue(decision.sequential());
        assertEquals(1_000_000_000.0, ParallelCostModel.fromConfig().getSetupCost());
    }

    @Test
    void invalidCostValueFallsBackToDefault() {
        System.setProperty(ParallelCostModel.PARALLEL_SETUP_COST, "not-a-number");
        assertEquals(1000.0, ParallelCostModel.fromConfig().getSetupCost());
        System.setProperty(ParallelCostModel.PARALLEL_TUPLE_COST, "not-a-number");
        assertEquals(0.001, ParallelCostModel.fromConfig().getTupleCost());
    }

    @Test
    void explainAnalyzeReportsTheChosenParallelPlan() {
        System.setProperty(ConfigLoader.PARALLEL_ADAPTIVE_CARDINALITY_THRESHOLD, "1");
        String plan = (String) database.executeQuery("EXPLAIN ANALYZE SELECT ID FROM CM_BIG", null);
        assertTrue(plan.contains("Parallelism: rows=5000"), plan);
        assertTrue(plan.contains("decision=parallel"), plan);
        assertTrue(plan.contains("parallel plan: rows=5000"), plan);
        assertTrue(plan.contains("chosen=parallel"), plan);
        assertFalse(plan.contains("chosen=sequential"), plan);
    }

    private ParallelCostModel.Decision choose(String tableName) {
        CostEstimator estimator = CostEstimator.fromConfig();
        Table table = database.getTable(tableName);
        AccessPath path = estimator.choosePath(table, List.of(), java.util.Set.of());
        return ParallelCostModel.fromConfig().choose(table, estimator, path, 4);
    }

    private static void seed(Table table, int rows) {
        List<Map<String, Object>> batch = new ArrayList<>(rows);
        for (int i = 1; i <= rows; i++) {
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("ID", i);
            row.put("VAL", i / 2.0d);
            batch.add(row);
        }
        table.bulkInsert(batch);
    }

    private void save(String key, String value) {
        original.put(key, System.getProperty(key));
        System.setProperty(key, value);
    }

    private static void restore(String key, String value) {
        if (value == null) {
            System.clearProperty(key);
        } else {
            System.setProperty(key, value);
        }
    }
}
