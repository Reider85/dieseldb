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
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Prompt 4 #157: DISABLE INDEXES defers rebuild until the load finishes. */
@ResourceLock("diesel.bulk.load.stats")
@Tag("query-full")
class DisableIndexesTest {
    private Database database;

    @TempDir
    Path tempDir;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE T (ID LONG PRIMARY KEY, NAME STRING)", null);
        database.executeQuery("CREATE INDEX IDX_T_NAME ON T(NAME)", null);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void rebuildsIndexAfterDeferredBulkLoad() throws IOException {
        Path file = csv("deferred.csv", 500);
        database.executeQuery("BULK INSERT T FROM '" + sqlPath(file)
                + "' WITH (BATCH SIZE 100, DISABLE INDEXES)", null);
        assertEquals(1L, matchedByName());
        assertTrue(indexes().contains("CREATE INDEX NAME ON T (NAME)"), indexes());
        reopen();
        assertEquals(1L, matchedByName());
    }

    @Test
    void immediateIndexesOptionKeepsThemMaintainedPerRow() throws IOException {
        Path file = csv("immediate.csv", 200);
        database.executeQuery("BULK INSERT T FROM '" + sqlPath(file)
                + "' WITH (INDEXES = immediate)", null);
        assertEquals(1L, matchedByName("name100"));
        assertTrue(indexes().contains("CREATE INDEX NAME ON T (NAME)"), indexes());
    }

    @Test
    void copyFromCanDeferIndexesAsWell() throws IOException {
        Path file = tempDir.resolve("copy.csv");
        Files.writeString(file, "ID,NAME\n1,A\n2,B\n");
        database.executeQuery("COPY T FROM '" + sqlPath(file)
                + "' WITH (FORMAT csv, HEADER true, DISABLE INDEXES)", null);
        assertEquals(2L, count());
        assertTrue(indexes().contains("CREATE INDEX NAME ON T (NAME)"), indexes());
    }

    private Path csv(String name, int rows) throws IOException {
        String content = "ID,NAME\n" + IntStream.rangeClosed(1, rows)
                .mapToObj(i -> i + ",name" + i + "\n")
                .collect(Collectors.joining());
        Path path = tempDir.resolve(name);
        Files.writeString(path, content);
        return path;
    }

    private void reopen() {
        database.close();
        database = new Database(tempDir.toString());
    }

    private String indexes() {
        return String.valueOf(database.executeQuery("SHOW CREATE INDEXES T", null));
    }

    private long count() {
        List<?> rows = (List<?>) database.executeQuery("SELECT COUNT(*) AS N FROM T", null);
        return ((Number) ((Map<?, ?>) rows.get(0)).get("N")).longValue();
    }

    private long matchedByName() {
        return matchedByName("name250");
    }

    private long matchedByName(String value) {
        List<?> rows = (List<?>) database.executeQuery(
                "SELECT COUNT(*) AS N FROM T WHERE NAME = '" + value + "'", null);
        return ((Number) ((Map<?, ?>) rows.get(0)).get("N")).longValue();
    }

    private static String sqlPath(Path path) {
        return path.toAbsolutePath().toString().replace('\\', '/');
    }
}
