package diesel;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import diesel.ConfigLoader;
import diesel.Database;
import diesel.executor.parallel.ParallelScanExecutor;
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
 * Scaled-down version of the #132 acceptance target (100M rows / 8 cores):
 * correctness is a hard assertion, wall-time a soft sanity check on this 4-core
 * machine.
 */
@Tag("perf")
@Isolated
@ResourceLock(ConfigLoader.PARALLEL_SCAN_ENABLED)
@ResourceLock(ConfigLoader.MAX_PARALLEL_WORKERS)
class ParallelScanSpeedTest {

    private static final int ROWS = 1_000_000;

    @TempDir
    Path tempDir;

    private Database database;
    private String originalFlag;
    private String originalWorkers;

    @BeforeEach
    void setUp() throws IOException {
        originalFlag = System.getProperty(ConfigLoader.PARALLEL_SCAN_ENABLED);
        originalWorkers = System.getProperty(ConfigLoader.MAX_PARALLEL_WORKERS);
        System.setProperty(ConfigLoader.PARALLEL_SCAN_ENABLED, "true");
        System.setProperty(ConfigLoader.MAX_PARALLEL_WORKERS, "4");
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE PS_BIG (ID LONG, VAL DOUBLE, NAME STRING)", null);
        Path csv = tempDir.resolve("ps_big.csv");
        try (BufferedWriter writer = Files.newBufferedWriter(csv, StandardCharsets.UTF_8)) {
            writer.write("ID,VAL,NAME\n");
            StringBuilder buffer = new StringBuilder();
            for (int i = 1; i <= ROWS; i++) {
                buffer.append(i).append(',').append(i * 0.5d).append(",n").append(i).append('\n');
                if (buffer.length() > 1 << 16) {
                    writer.write(buffer.toString());
                    buffer.setLength(0);
                }
            }
            writer.write(buffer.toString());
        }
        database.bulkLoadCSV("PS_BIG", csv);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
        restore(ConfigLoader.PARALLEL_SCAN_ENABLED, originalFlag);
        restore(ConfigLoader.MAX_PARALLEL_WORKERS, originalWorkers);
    }

    @Test
    @Timeout(300)
    void oneMillionRowAggregateMatchesSequentialAndReportsTiming() {
        String sql = "SELECT SUM(VAL), COUNT(*) FROM PS_BIG";
        System.setProperty(ConfigLoader.PARALLEL_SCAN_ENABLED, "false");
        database.executeQuery(sql, null);
        System.setProperty(ConfigLoader.PARALLEL_SCAN_ENABLED, "true");
        database.executeQuery(sql, null);

        diesel.Table probeTable = database.getTable("PS_BIG");
        ParallelScanExecutor.scan(probeTable, 4);
        probeTable.getLiveRows();
        long rawParallelStart = System.nanoTime();
        ParallelScanExecutor.scan(probeTable, 4);
        long rawParallelNanos = System.nanoTime() - rawParallelStart;
        long rawSerialStart = System.nanoTime();
        probeTable.getLiveRows();
        long rawSerialNanos = System.nanoTime() - rawSerialStart;
        System.out.printf("Raw scan: serial=%d ms, parallel=%d ms%n",
                rawSerialNanos / 1_000_000L, rawParallelNanos / 1_000_000L);

        long bestSerial = Long.MAX_VALUE;
        long bestParallel = Long.MAX_VALUE;
        Object serial = null;
        Object parallel = null;
        for (int attempt = 0; attempt < 2; attempt++) {
            System.setProperty(ConfigLoader.PARALLEL_SCAN_ENABLED, "false");
            long serialStart = System.nanoTime();
            serial = database.executeQuery(sql, null);
            bestSerial = Math.min(bestSerial, System.nanoTime() - serialStart);

            System.setProperty(ConfigLoader.PARALLEL_SCAN_ENABLED, "true");
            long parallelStart = System.nanoTime();
            parallel = database.executeQuery(sql, null);
            bestParallel = Math.min(bestParallel, System.nanoTime() - parallelStart);
        }

        assertEquals(serial, parallel);
        System.out.printf("ParallelScanSpeedTest: serial=%d ms, parallel=%d ms, ratio=%.2f%n",
                bestSerial / 1_000_000L, bestParallel / 1_000_000L,
                bestSerial / (double) Math.max(1L, bestParallel));
        assertTrue(bestParallel < bestSerial * 4L,
                "parallel path pathologically slower: " + bestParallel + " vs " + bestSerial + " ns");
    }

    private static void restore(String key, String value) {
        if (value == null) {
            System.clearProperty(key);
        } else {
            System.setProperty(key, value);
        }
    }
}
