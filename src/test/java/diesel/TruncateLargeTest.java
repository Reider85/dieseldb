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

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() throws IOException {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE TR_LARGE_WARM (ID LONG)", null);
        database.executeQuery("INSERT INTO TR_LARGE_WARM (ID) VALUES (1)", null);
        database.executeQuery("TRUNCATE TABLE TR_LARGE_WARM", null);
        database.executeQuery("CREATE TABLE TR_LARGE (ID LONG, VAL DOUBLE, NAME STRING)", null);
        Path csv = tempDir.resolve("tr_large.csv");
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
        database.bulkLoadCSV("TR_LARGE", csv);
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
    void oneMillionRowsAreTruncatedInOneAtomicStep() {
        Table table = database.getTable("TR_LARGE");
        assertEquals(ROWS, table.getRawRowCount());
        long versionBefore = table.getVersion();

        long started = System.nanoTime();
        database.executeQuery("TRUNCATE TABLE TR_LARGE", null);
        long elapsedMs = (System.nanoTime() - started) / 1_000_000;

        assertEquals(0, count());
        assertEquals(0, table.getRawRowCount());
        assertEquals(versionBefore + 1, table.getVersion());
        assertEquals(0, table.getDeletedCount());
        assertTrue(elapsedMs < 50, "TRUNCATE took " + elapsedMs + " ms for 1M rows");
    }
}
