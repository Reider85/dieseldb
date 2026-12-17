package diesel;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Prompt 4 #155: 1M-row CSV bulk load must stay far below a manual INSERT loop. */
@Tag("perf")
@Isolated
class BulkInsertPerformanceTest {
    private static final int ROWS = 1_000_000;
    private Database database;

    @TempDir
    Path tempDir;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE LOADTEST (ID LONG PRIMARY KEY, NAME STRING)", null);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void oneMillionCsvRowsLoadInUnderThirtySeconds() throws IOException {
        Path csv = tempDir.resolve("million.csv");
        try (BufferedWriter w = Files.newBufferedWriter(csv, StandardCharsets.UTF_8)) {
            w.write("ID,NAME\n");
            StringBuilder batch = new StringBuilder();
            for (int i = 1; i <= ROWS; i++) {
                batch.append(i).append(",User").append(i).append('\n');
                if (batch.length() > 1 << 16) {
                    w.write(batch.toString());
                    batch.setLength(0);
                }
            }
            w.write(batch.toString());
        }

        long start = System.nanoTime();
        Object result = database.executeQuery(
                "BULK INSERT INTO LOADTEST FROM '" + sqlPath(csv) + "'", null);
        long elapsedMs = (System.nanoTime() - start) / 1_000_000L;
        assertTrue(result.toString().contains("Bulk inserted " + ROWS + " rows"), result.toString());
        assertTrue(elapsedMs < 30_000, "1M-row bulk load took " + elapsedMs + " ms");

        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows = (List<Map<String, Object>>) database.executeQuery(
                "SELECT COUNT(*) AS N FROM LOADTEST", null);
        assertEquals(ROWS, ((Number) rows.get(0).get("N")).intValue());
    }

    private static String sqlPath(Path path) {
        return path.toAbsolutePath().toString().replace('\\', '/');
    }
}
