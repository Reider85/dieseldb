package diesel;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Prompt 4 #156: COPY FROM compatibility with psql-produced files. */
@Tag("query-full")
class CopyFromTest {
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
    void readsPsqlTextOutputWithTabDelimiterAndNullMarker() throws IOException {
        Path file = write("psql.txt", "1\tAlice\t25\n2\tBob\\tJr\t\\N\n");
        Object result = database.executeQuery("COPY T FROM '" + sqlPath(file) + "'", null);
        assertEquals("COPY 2", result);
        List<?> rows = rows("SELECT ID, NAME, AGE FROM T ORDER BY ID");
        assertEquals("Alice", value(rows.get(0), "NAME"));
        assertEquals("Bob\tJr", value(rows.get(1), "NAME"));
        assertNull(value(rows.get(1), "AGE"));
    }

    @Test
    void readsCsvWithAllWithOptions() throws IOException {
        Path file = write("options.csv",
                "ID;NAME;AGE\n1;\"Doe; Jane\";25\n2;NULL;30\n3;\"NULL\";NULL\n4;\"a\\\"b\";40\n");
        Object result = database.executeQuery("COPY T FROM '" + sqlPath(file)
                + "' WITH (FORMAT csv, HEADER true, DELIMITER ';', NULL 'NULL', QUOTE '\"', ESCAPE '\\')", null);
        assertEquals("COPY 4", result);
        List<?> rows = rows("SELECT ID, NAME, AGE FROM T ORDER BY ID");
        assertEquals("Doe; Jane", value(rows.get(0), "NAME"));
        assertNull(value(rows.get(1), "NAME"));
        assertEquals("NULL", value(rows.get(2), "NAME"));
        assertEquals("a\"b", value(rows.get(3), "NAME"));
    }

    @Test
    void failedCopyLoadsNoPartialRows() throws IOException {
        Path file = write("bad.csv", "ID,NAME,AGE\n1,A,25\n1,B,30\n");
        RuntimeException error = assertThrows(RuntimeException.class,
                () -> database.executeQuery("COPY T FROM '" + sqlPath(file)
                        + "' WITH (FORMAT csv, HEADER true)", null));
        assertTrue(error.getMessage().contains("bad.csv:"));
        assertEquals(0L, count(null));
    }

    @Test
    void failedExplicitCopyPreservesLoadErrorAndRollsBack() throws IOException {
        Path file = write("bad-explicit.csv", "ID,NAME,AGE\n1,A,25\n1,B,30\n");
        UUID tx = begin();
        RuntimeException error = assertThrows(RuntimeException.class,
                () -> database.executeQuery("COPY T FROM '" + sqlPath(file)
                        + "' WITH (FORMAT csv, HEADER true)", tx));
        assertTrue(error.getMessage().contains("bad-explicit.csv:"));
        assertEquals(0L, count(null));
    }

    @Test
    void copyParticipatesInExplicitTransaction() throws IOException {
        Path file = write("tx.csv", "ID,NAME,AGE\n1,A,25\n2,B,30\n");
        UUID tx = begin();
        assertEquals("COPY 2", database.executeQuery("COPY T FROM '" + sqlPath(file)
                + "' WITH (FORMAT csv, HEADER true)", tx));
        assertEquals(2L, count(tx));
        database.executeQuery("ROLLBACK", tx);
        assertEquals(0L, count(null));
    }

    @Test
    void rejectsMissingFileAndEmbeddedStdin() {
        assertThrows(RuntimeException.class, () -> database.executeQuery(
                "COPY T FROM '" + sqlPath(tempDir.resolve("missing.csv")) + "'", null));
        RuntimeException error = assertThrows(RuntimeException.class,
                () -> database.executeQuery("COPY T FROM STDIN", null));
        assertTrue(error.getMessage().contains("libpq client"));
    }

    private UUID begin() {
        String result = (String) database.executeQuery("BEGIN", null);
        return UUID.fromString(result.substring("Transaction started: ".length()));
    }

    private long count(UUID tx) {
        List<?> rows = (List<?>) database.executeQuery("SELECT COUNT(*) AS N FROM T", tx);
        return ((Number) value(rows.get(0), "N")).longValue();
    }

    private List<?> rows(String sql) {
        return (List<?>) database.executeQuery(sql, null);
    }

    private static Object value(Object row, String column) {
        return ((Map<?, ?>) row).get(column);
    }

    private Path write(String name, String content) throws IOException {
        Path path = tempDir.resolve(name);
        Files.writeString(path, content);
        return path;
    }

    private static String sqlPath(Path path) {
        return path.toAbsolutePath().toString().replace('\\', '/');
    }
}
