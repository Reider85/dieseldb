package diesel;

import diesel.bulk.BulkProgressReporter;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.ResourceLock;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Prompt 4 #157: progress callback and BULK STATUS polling. */
@ResourceLock("diesel.bulk.load.stats")
@Tag("query-full")
class ProgressTest {
    private Database database;

    @TempDir
    Path tempDir;

    private final List<BulkProgressReporter.Snapshot> snapshots = new ArrayList<>();

    @BeforeEach
    void setUp() {
        snapshots.clear();
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE T (ID LONG PRIMARY KEY, NAME STRING)", null);
        database.setBulkProgressListener(snapshots::add);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.clearBulkProgressListener();
            database.close();
            database = null;
        }
    }

    @Test
    void callbackReceivesMonotonicPercentCompletion() throws IOException {
        Path file = csv(2000);
        database.executeQuery("BULK INSERT T FROM '" + sqlPath(file)
                + "' WITH (BATCH SIZE 500, PROGRESS true)", null);
        assertFalse(snapshots.isEmpty());
        int previous = -1;
        for (BulkProgressReporter.Snapshot snapshot : snapshots) {
            assertTrue(snapshot.percent >= previous, "percent went backwards: " + snapshot.percent);
            previous = snapshot.percent;
        }
        assertEquals(100, snapshots.get(snapshots.size() - 1).percent);
        assertEquals("COMPLETED", snapshots.get(snapshots.size() - 1).state);
        assertEquals(2000L, snapshots.get(snapshots.size() - 1).rowsLoaded);
        assertEquals(100, ((Number) status("PROGRESS_PERCENT")).intValue());
        assertEquals("COMPLETED", status("STATE"));
        assertEquals(4L, ((Number) status("BATCH_COMMITS")).longValue());
    }

    @Test
    void copyFromReportsProgressToo() throws IOException {
        Path file = tempDir.resolve("progress.csv");
        Files.writeString(file, "ID,NAME\n1,A\n2,B\n3,C\n");
        database.executeQuery("COPY T FROM '" + sqlPath(file)
                + "' WITH (FORMAT csv, HEADER true, PROGRESS true)", null);
        assertFalse(snapshots.isEmpty());
        assertEquals(100, snapshots.get(snapshots.size() - 1).percent);
        assertEquals(3L, snapshots.get(snapshots.size() - 1).rowsLoaded);
    }

    private Path csv(int rows) throws IOException {
        String content = "ID,NAME\n" + IntStream.rangeClosed(1, rows)
                .mapToObj(i -> i + ",name" + i + "\n")
                .collect(Collectors.joining());
        Path path = tempDir.resolve("progress.csv");
        Files.writeString(path, content);
        return path;
    }

    private Object status(String key) {
        List<?> rows = (List<?>) database.executeQuery("BULK STATUS", null);
        return ((Map<?, ?>) rows.get(0)).get(key);
    }

    private static String sqlPath(Path path) {
        return path.toAbsolutePath().toString().replace('\\', '/');
    }
}
