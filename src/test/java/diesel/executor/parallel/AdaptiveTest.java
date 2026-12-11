package diesel.executor.parallel;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import diesel.ConfigLoader;
import diesel.Database;
import diesel.Table;
import diesel.optimizer.ParallelCostModel;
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
@ResourceLock(ConfigLoader.PARALLEL_SCAN_ENABLED)
@ResourceLock(ConfigLoader.PARALLEL_AGGREGATION_ENABLED)
@ResourceLock(ConfigLoader.MAX_PARALLEL_WORKERS)
@ResourceLock(ConfigLoader.PARALLEL_ADAPTIVE_CARDINALITY_THRESHOLD)
@ResourceLock(ParallelCostModel.PARALLEL_SETUP_COST)
@ResourceLock(ParallelCostModel.PARALLEL_TUPLE_COST)
class AdaptiveTest {

    private static final int ROWS = 10_000;

    @TempDir
    Path tempDir;

    private Database database;
    private Map<String, String> original;

    @BeforeEach
    void setUp() {
        original = new LinkedHashMap<>();
        save(ConfigLoader.PARALLEL_SCAN_ENABLED, "true");
        save(ConfigLoader.PARALLEL_AGGREGATION_ENABLED, "true");
        save(ConfigLoader.MAX_PARALLEL_WORKERS, "4");
        save(ConfigLoader.PARALLEL_ADAPTIVE_CARDINALITY_THRESHOLD, "100000");
        save(ParallelCostModel.PARALLEL_SETUP_COST, "0");
        save(ParallelCostModel.PARALLEL_TUPLE_COST, "0");

        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE ADAPT (ID INTEGER, VAL DOUBLE)", null);
        Table table = database.getTable("ADAPT");
        List<Map<String, Object>> rows = new ArrayList<>(ROWS);
        for (int i = 1; i <= ROWS; i++) {
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("ID", i);
            row.put("VAL", i / 2.0d);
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
        original.forEach(AdaptiveTest::restore);
    }

    @Test
    void tenThousandRowsStaySequential() {
        String scanPlan = (String) database.executeQuery("EXPLAIN SELECT ID FROM ADAPT", null);
        assertFalse(scanPlan.contains("Parallel Scan"), scanPlan);
        String aggregatePlan = (String) database.executeQuery("EXPLAIN SELECT SUM(VAL) FROM ADAPT", null);
        assertFalse(aggregatePlan.contains("Parallel Aggregate"), aggregatePlan);
        assertTrue(scanPlan.contains("Parallelism: rows=10000, threshold=100000"), scanPlan);
        assertTrue(scanPlan.contains("decision=sequential"), scanPlan);
    }

    @Test
    void loweringThresholdEnablesParallelPlans() {
        System.setProperty(ConfigLoader.PARALLEL_ADAPTIVE_CARDINALITY_THRESHOLD, "1");
        String scanPlan = (String) database.executeQuery("EXPLAIN SELECT ID FROM ADAPT", null);
        assertTrue(scanPlan.contains("Parallel Scan ADAPT (workers=4, ranges=4)"), scanPlan);
        String aggregatePlan = (String) database.executeQuery("EXPLAIN SELECT SUM(VAL) FROM ADAPT", null);
        assertTrue(aggregatePlan.contains("Parallel Aggregate ADAPT (workers=4, ranges=4)"), aggregatePlan);
        assertTrue(scanPlan.contains("decision=parallel"), scanPlan);
    }

    @Test
    void thresholdBoundaryIsInclusive() {
        System.setProperty(ConfigLoader.PARALLEL_ADAPTIVE_CARDINALITY_THRESHOLD, "10000");
        assertTrue(((String) database.executeQuery("EXPLAIN SELECT ID FROM ADAPT", null))
                .contains("Parallel Scan ADAPT"), "rows == threshold must parallelize");
        System.setProperty(ConfigLoader.PARALLEL_ADAPTIVE_CARDINALITY_THRESHOLD, "10001");
        assertFalse(((String) database.executeQuery("EXPLAIN SELECT ID FROM ADAPT", null))
                .contains("Parallel Scan ADAPT"), "rows < threshold must stay sequential");
    }

    @Test
    void deciderUsesCardinalityAndWorkerCount() {
        assertTrue(AdaptiveParallelismDecider.decide(9_999L, 10_000L, 4).sequential());
        assertTrue(AdaptiveParallelismDecider.decide(10_000L, 10_000L, 4).parallel());
        assertTrue(AdaptiveParallelismDecider.decide(10_000L, 10_000L, 1).sequential());
        assertEquals(10_000L, AdaptiveParallelismDecider.cardinality(database.getTable("ADAPT")));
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
