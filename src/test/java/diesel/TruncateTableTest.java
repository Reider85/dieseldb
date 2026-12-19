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

/** prompt4 #151: TRUNCATE removes all rows in one O(1) operation. */
@Tag("query")
@Isolated
class TruncateTableTest {

    private static final int ROWS = 100_000;
    private static final int TRUNCATE_ROUNDS = 5;
    private static final long LOCAL_TRUNCATE_LIMIT_MS = 50;
    private static final long CI_TRUNCATE_LIMIT_MS = 500;

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        dropIfPresent("TR_BIG");
        dropIfPresent("TR_WARM");
        database.executeQuery("CREATE TABLE TR_WARM (ID LONG)", null);
        database.executeQuery("INSERT INTO TR_WARM (ID) VALUES (1)", null);
        database.executeQuery("TRUNCATE TABLE TR_WARM", null);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    private void dropIfPresent(String table) {
        try {
            database.dropTable(table);
        } catch (TableNotFoundException ignored) {
            // not created yet
        }
    }

    @SuppressWarnings("unchecked")
    private long count(String table) {
        List<Map<String, Object>> rows = (List<Map<String, Object>>) database.executeQuery(
                "SELECT COUNT(*) FROM " + table, null);
        return ((Number) rows.get(0).values().iterator().next()).longValue();
    }

    private static long truncateLimitMs() {
        return System.getenv("CI") != null ? CI_TRUNCATE_LIMIT_MS : LOCAL_TRUNCATE_LIMIT_MS;
    }

    private Path bulkLoadBigTable() throws IOException {
        database.executeQuery("CREATE TABLE TR_BIG (ID LONG, VAL DOUBLE, NAME STRING)", null);
        Path csv = tempDir.resolve("tr_big_fixture.csv");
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
        database.bulkLoadCSV("TR_BIG", csv);
        return csv;
    }

    @Test
    void hundredThousandRowsAreTruncatedInOneAtomicStep() throws IOException {
        Path csv = bulkLoadBigTable();
        Table table = database.getTable("TR_BIG");

        // Warm up the big-table truncate path (class loading/JIT, persist flusher).
        database.executeQuery("TRUNCATE TABLE TR_BIG", null);

        long bestMs = Long.MAX_VALUE;
        StringBuilder samples = new StringBuilder();
        for (int round = 0; round < TRUNCATE_ROUNDS; round++) {
            database.bulkLoadCSV("TR_BIG", csv);
            assertEquals(ROWS, table.getRawRowCount(),
                    "round " + round + " must reload all rows");
            long versionBefore = table.getVersion();

            long started = System.nanoTime();
            String result = (String) database.executeQuery("TRUNCATE TABLE TR_BIG", null);
            long elapsedMs = (System.nanoTime() - started) / 1_000_000;

            assertEquals(0, count("TR_BIG"), "TRUNCATE must leave zero rows");
            assertEquals(0, table.getRawRowCount(), "physical row set must be empty");
            assertTrue(result.contains("TR_BIG"), "the statement reports the truncated table");
            assertEquals(versionBefore + 1, table.getVersion(),
                    "one atomic mutation, not one version bump per row");
            assertEquals(0, table.getDeletedCount(), "tombstones must be reset by truncate");

            if (round > 0) {
                samples.append(", ");
            }
            samples.append(elapsedMs);
            bestMs = Math.min(bestMs, elapsedMs);
        }
        long limitMs = truncateLimitMs();
        assertTrue(bestMs < limitMs,
                "TRUNCATE took " + bestMs + " ms (best of " + TRUNCATE_ROUNDS
                        + ", samples=[" + samples + "] ms) for 100k rows, expected < "
                        + limitMs + " ms");
    }

    @Test
    void truncatedTableStaysEmptyAfterRestart() throws IOException {
        bulkLoadBigTable();
        database.executeQuery("TRUNCATE TABLE TR_BIG", null);
        database.close();
        database = new Database(tempDir.toString());

        assertEquals(0, count("TR_BIG"));
        assertEquals(0, database.getTable("TR_BIG").getRawRowCount());
    }
}
