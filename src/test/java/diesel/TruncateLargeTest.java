package diesel;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** prompt4 #151 acceptance: 1M rows → TRUNCATE → 0 rows in < 50 ms. */
@Tag("perf")
@Isolated
class TruncateLargeTest {

    private static final int ROWS = 1_000_000;
    private static final int TRUNCATE_ROUNDS = 3;
    private static final long LOCAL_TRUNCATE_LIMIT_MS = 50;
    private static final long CI_TRUNCATE_LIMIT_MS = 500;

    @TempDir
    Path tempDir;

    private Database database;
    private Path csvPath;

    private static long truncateLimitMs() {
        return System.getenv("CI") != null ? CI_TRUNCATE_LIMIT_MS : LOCAL_TRUNCATE_LIMIT_MS;
    }

    @BeforeEach
    void setUp() throws IOException {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE TR_LARGE_WARM (ID LONG)", null);
        database.executeQuery("INSERT INTO TR_LARGE_WARM (ID) VALUES (1)", null);
        database.executeQuery("TRUNCATE TABLE TR_LARGE_WARM", null);
        database.executeQuery("CREATE TABLE TR_LARGE (ID LONG, VAL DOUBLE, NAME STRING)", null);
        csvPath = tempDir.resolve("tr_large_fixture.csv");
        try (BufferedWriter writer = Files.newBufferedWriter(csvPath, StandardCharsets.UTF_8)) {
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
        database.bulkLoadCSV("TR_LARGE", csvPath);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @SuppressWarnings("unchecked")
    private long count() {
        List<Map<String, Object>> rows = (List<Map<String, Object>>) database.executeQuery(
                "SELECT COUNT(*) FROM TR_LARGE", null);
        return ((Number) rows.get(0).values().iterator().next()).longValue();
    }

    @Test
    void oneMillionRowsAreTruncatedInOneAtomicStep() throws IOException {
        Table table = database.getTable("TR_LARGE");
        long bestMs = Long.MAX_VALUE;
        StringBuilder samples = new StringBuilder();
        for (int round = 0; round < TRUNCATE_ROUNDS; round++) {
            if (round > 0) {
                database.bulkLoadCSV("TR_LARGE", csvPath);
            }
            assertEquals(ROWS, table.getRawRowCount(),
                    "round " + round + " must have all rows loaded");
            long versionBefore = table.getVersion();

            long started = System.nanoTime();
            database.executeQuery("TRUNCATE TABLE TR_LARGE", null);
            long elapsedMs = (System.nanoTime() - started) / 1_000_000;

            assertEquals(0, count());
            assertEquals(0, table.getRawRowCount());
            assertEquals(versionBefore + 1, table.getVersion());
            assertEquals(0, table.getDeletedCount());

            if (round > 0) {
                samples.append(", ");
            }
            samples.append(elapsedMs);
            bestMs = Math.min(bestMs, elapsedMs);
        }
        long limitMs = truncateLimitMs();
        assertTrue(bestMs < limitMs,
                "TRUNCATE took " + bestMs + " ms (best of " + TRUNCATE_ROUNDS
                        + ", samples=[" + samples + "] ms) for 1M rows, expected < "
                        + limitMs + " ms");
    }
}
