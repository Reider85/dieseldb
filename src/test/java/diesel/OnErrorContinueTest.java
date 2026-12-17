package diesel;

import ch.qos.logback.classic.Level;
import diesel.bulk.BulkErrorHandler;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.ResourceLock;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Prompt 4 #157: ON ERROR = continue skips bad rows and reports file:line:column. */
@ResourceLock("diesel.bulk.load.stats")
@Tag("query-full")
class OnErrorContinueTest {
    private Database database;

    @TempDir
    Path tempDir;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE T (ID LONG PRIMARY KEY, NAME STRING, AGE INTEGER)", null);
        BulkErrorHandler.resetStats();
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void skipsBadRowAtLine5000AndLoadsEveryOtherRow() throws IOException {
        Path file = write("bad5000.csv", 5002, 5000);
        Object result = database.executeQuery("BULK INSERT T FROM '" + sqlPath(file)
                + "' WITH (BATCH SIZE 1000, ON ERROR = continue)", null);
        assertTrue(result.toString().contains("skipped 1 bad rows"), result.toString());
        assertEquals(5001L, count());
        assertEquals(5001L, countWhereAge());
        assertEquals("name5002", firstName());
        assertEquals(1L, number("ROWS_SKIPPED"));
        String report = String.valueOf(statusValue("BAD_ROWS"));
        assertTrue(report.contains("bad5000.csv:5001:AGE"), report);
        assertFalse(String.valueOf(statusValue("STATE")).isEmpty());
    }

    @Test
    void logsFileLineColumnForEachSkippedRow() throws IOException {
        Path file = write("twobad.csv", 6, 2, 5);
        try (Slf4jLogCapture logs = new Slf4jLogCapture(BulkErrorHandler.class, Level.WARN)) {
            database.executeQuery("BULK INSERT T FROM '" + sqlPath(file)
                    + "' WITH (ON ERROR = continue)", null);
            assertEquals(2, logs.eventsMatching(Level.WARN, "twobad.csv:").size());
        }
        assertEquals(4L, count());
        assertEquals(2L, number("ROWS_SKIPPED"));
    }

    @Test
    void copyFromAlsoSupportsContinue() throws IOException {
        Path file = tempDir.resolve("copy.csv");
        Files.writeString(file, "ID,NAME,AGE\n1,A,25\n2,B,abc\n3,C,35\n");
        Object result = database.executeQuery("COPY T FROM '" + sqlPath(file)
                + "' WITH (FORMAT csv, HEADER true, ON ERROR = continue)", null);
        assertEquals("COPY 2", result);
        assertEquals(2L, count());
        assertTrue(String.valueOf(statusValue("BAD_ROWS")).contains("copy.csv:3:AGE"));
    }

    private Path write(String name, int rows, int... badRows) throws IOException {
        StringBuilder content = new StringBuilder("ID,NAME,AGE\n");
        for (int i = 1; i <= rows; i++) {
            final int row = i;
            boolean bad = IntStream.of(badRows).anyMatch(b -> b == row);
            content.append(i).append(",name").append(i).append(',')
                    .append(bad ? "abc" : 25).append('\n');
        }
        Path path = tempDir.resolve(name);
        Files.writeString(path, content.toString());
        return path;
    }

    private Object statusValue(String key) {
        List<?> rows = (List<?>) database.executeQuery("BULK STATUS", null);
        return ((Map<?, ?>) rows.get(0)).get(key);
    }

    private long number(String key) {
        return ((Number) statusValue(key)).longValue();
    }

    private long count() {
        List<?> rows = (List<?>) database.executeQuery("SELECT COUNT(*) AS N FROM T", null);
        return ((Number) ((Map<?, ?>) rows.get(0)).get("N")).longValue();
    }

    private long countWhereAge() {
        List<?> rows = (List<?>) database.executeQuery("SELECT COUNT(*) AS N FROM T WHERE AGE = 25", null);
        return ((Number) ((Map<?, ?>) rows.get(0)).get("N")).longValue();
    }

    private Object firstName() {
        List<?> rows = (List<?>) database.executeQuery("SELECT NAME FROM T ORDER BY ID DESC", null);
        return ((Map<?, ?>) rows.get(0)).get("NAME");
    }

    private static String sqlPath(Path path) {
        return path.toAbsolutePath().toString().replace('\\', '/');
    }
}
