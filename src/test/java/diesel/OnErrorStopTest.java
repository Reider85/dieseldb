package diesel;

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
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Prompt 4 #157: ON ERROR = stop (default) aborts on the first bad row. */
@ResourceLock("diesel.bulk.load.stats")
@Tag("query-full")
class OnErrorStopTest {
    private Database database;

    @TempDir
    Path tempDir;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE T (ID LONG PRIMARY KEY, NAME STRING, AGE INTEGER)", null);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void abortsAndRollsBackTheWholeStatement() throws IOException {
        Path file = tempDir.resolve("stop.csv");
        Files.writeString(file, "ID,NAME,AGE\n1,A,25\n2,B,abc\n3,C,35\n");
        RuntimeException error = assertThrows(RuntimeException.class,
                () -> database.executeQuery("BULK INSERT T FROM '" + sqlPath(file)
                        + "' WITH (PROGRESS true)", null));
        assertTrue(error.getMessage().contains("stop.csv:3:AGE"), error.getMessage());
        assertEquals(0L, count(null));
        assertEquals("FAILED", status("STATE"));
    }

    @Test
    void copyFromStopLeavesNoPartialRows() throws IOException {
        Path file = tempDir.resolve("stopcopy.csv");
        Files.writeString(file, "ID,NAME,AGE\n1,A,25\n1,B,30\n");
        RuntimeException error = assertThrows(RuntimeException.class,
                () -> database.executeQuery("COPY T FROM '" + sqlPath(file)
                        + "' WITH (FORMAT csv, HEADER true)", null));
        assertTrue(error.getMessage().contains("stopcopy.csv:"), error.getMessage());
        assertEquals(0L, count(null));
    }

    @Test
    void explicitStopOptionsAreRecognizedAndEarlierTransactionWorkSurvives() throws IOException {
        Path first = tempDir.resolve("first.csv");
        Files.writeString(first, "ID,NAME,AGE\n1,A,25\n");
        Path bad = tempDir.resolve("bad.csv");
        Files.writeString(bad, "ID,NAME,AGE\n2,B,abc\n");
        UUID tx = begin();
        database.executeQuery("BULK INSERT T FROM '" + sqlPath(first) + "'", tx);
        assertThrows(RuntimeException.class, () -> database.executeQuery(
                "BULK INSERT T FROM '" + sqlPath(bad) + "' WITH (ON ERROR = stop)", tx));
        assertEquals(1L, count(tx));
        database.executeQuery("COMMIT", tx);
        assertEquals(1L, count(null));
    }

    private UUID begin() {
        String result = (String) database.executeQuery("BEGIN", null);
        return UUID.fromString(result.substring("Transaction started: ".length()));
    }

    private Object status(String key) {
        List<?> rows = (List<?>) database.executeQuery("BULK STATUS", null);
        return ((Map<?, ?>) rows.get(0)).get(key);
    }

    private long count(UUID tx) {
        List<?> rows = (List<?>) database.executeQuery("SELECT COUNT(*) AS N FROM T", tx);
        return ((Number) ((Map<?, ?>) rows.get(0)).get("N")).longValue();
    }

    private static String sqlPath(Path path) {
        return path.toAbsolutePath().toString().replace('\\', '/');
    }
}
