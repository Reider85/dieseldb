package diesel;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import diesel.ConfigLoader;
import diesel.Database;
import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.api.parallel.ResourceLock;

/**
 * Scaled-down version of the #133 acceptance target (100M rows / 8 cores /
 * 6-8x): correctness is a hard assertion, wall-time a soft sanity check on
 * this 4-core machine.
 */
@Tag("perf")
@Isolated
@ResourceLock(ConfigLoader.PARALLEL_AGGREGATION_ENABLED)
@ResourceLock(ConfigLoader.PARALLEL_SCAN_ENABLED)
@ResourceLock(ConfigLoader.MAX_PARALLEL_WORKERS)
@ResourceLock(ConfigLoader.EXECUTOR_MODE)
class ParallelAggregationSpeedTest {

    private static final int ROWS = 1_000_000;

    @TempDir
    Path tempDir;

    private Database database;
    private String originalAggregation;
    private String originalScan;
    private String originalWorkers;
    private String originalVector;
    private String originalMode;

    @BeforeEach
    void setUp() throws IOException {
        originalAggregation = System.getProperty(ConfigLoader.PARALLEL_AGGREGATION_ENABLED);
        originalScan = System.getProperty(ConfigLoader.PARALLEL_SCAN_ENABLED);
        originalWorkers = System.getProperty(ConfigLoader.MAX_PARALLEL_WORKERS);
        originalVector = System.getProperty("diesel.aggregate.vector.disabled");
        originalMode = System.getProperty(ConfigLoader.EXECUTOR_MODE);
        System.setProperty(ConfigLoader.EXECUTOR_MODE, "row");
        System.setProperty(ConfigLoader.PARALLEL_AGGREGATION_ENABLED, "true");
        System.setProperty(ConfigLoader.PARALLEL_SCAN_ENABLED, "false");
        System.setProperty(ConfigLoader.MAX_PARALLEL_WORKERS, "4");
        System.setProperty("diesel.aggregate.vector.disabled", "true");
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE PAGG_BIG (ID LONG, VAL DOUBLE, GRP STRING)", null);
        Path csv = tempDir.resolve("pagg_big.csv");
        try (BufferedWriter writer = Files.newBufferedWriter(csv, StandardCharsets.UTF_8)) {
            writer.write("ID,VAL,GRP\n");
            StringBuilder buffer = new StringBuilder();
            for (int i = 1; i <= ROWS; i++) {
                buffer.append(i).append(',').append(i * 0.5d).append(",g").append(i % 8).append('\n');
                if (buffer.length() > 1 << 16) {
                    writer.write(buffer.toString());
                    buffer.setLength(0);
                }
            }
            writer.write(buffer.toString());
        }
        database.bulkLoadCSV("PAGG_BIG", csv);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
        restore(ConfigLoader.PARALLEL_AGGREGATION_ENABLED, originalAggregation);
        restore(ConfigLoader.PARALLEL_SCAN_ENABLED, originalScan);
        restore(ConfigLoader.MAX_PARALLEL_WORKERS, originalWorkers);
        restore("diesel.aggregate.vector.disabled", originalVector);
        restore(ConfigLoader.EXECUTOR_MODE, originalMode);
    }

    @Test
    @Timeout(300)
    void oneMillionRowAggregatesMatchSequentialAndReportTiming() {
        String sql = "SELECT SUM(VAL), COUNT(*), AVG(VAL) FROM PAGG_BIG";
        System.setProperty(ConfigLoader.PARALLEL_AGGREGATION_ENABLED, "false");
        database.executeQuery(sql, null);
        System.setProperty(ConfigLoader.PARALLEL_AGGREGATION_ENABLED, "true");
        database.executeQuery(sql, null);

        long bestSerial = Long.MAX_VALUE;
        long bestParallel = Long.MAX_VALUE;
        Object serial = null;
        Object parallel = null;
        for (int attempt = 0; attempt < 2; attempt++) {
            System.setProperty(ConfigLoader.PARALLEL_AGGREGATION_ENABLED, "false");
            long serialStart = System.nanoTime();
            serial = database.executeQuery(sql, null);
            bestSerial = Math.min(bestSerial, System.nanoTime() - serialStart);

            System.setProperty(ConfigLoader.PARALLEL_AGGREGATION_ENABLED, "true");
            long parallelStart = System.nanoTime();
            parallel = database.executeQuery(sql, null);
            bestParallel = Math.min(bestParallel, System.nanoTime() - parallelStart);
        }

        assertEquals(serial, parallel);
        System.out.printf("ParallelAggregationSpeedTest: serial=%d ms, parallel=%d ms, ratio=%.2f%n",
                bestSerial / 1_000_000L, bestParallel / 1_000_000L,
                bestSerial / (double) Math.max(1L, bestParallel));
        assertTrue(bestParallel < bestSerial * 4L,
                "parallel path pathologically slower: " + bestParallel + " vs " + bestSerial + " ns");
    }

    @Test
    @Timeout(300)
    void oneMillionRowGroupByMatchesSequential() {
        String sql = "SELECT GRP, SUM(VAL), COUNT(*), MIN(VAL), MAX(VAL), AVG(VAL) "
                + "FROM PAGG_BIG GROUP BY GRP";
        Object parallel = database.executeQuery(sql, null);
        System.setProperty(ConfigLoader.PARALLEL_AGGREGATION_ENABLED, "false");
        try {
            assertEquals(database.executeQuery(sql, null), parallel);
        } finally {
            System.setProperty(ConfigLoader.PARALLEL_AGGREGATION_ENABLED, "true");
        }
    }

    private static void restore(String key, String value) {
        if (value == null) {
            System.clearProperty(key);
        } else {
            System.setProperty(key, value);
        }
    }
}
