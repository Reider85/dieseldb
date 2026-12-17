package diesel;

import diesel.bulk.BulkBatchCommitter;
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
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Prompt 4 #157: BATCH SIZE commits every N rows in autocommit mode. */
@ResourceLock("diesel.bulk.load.stats")
@Tag("query-full")
class BatchSizeTest {
    private Database database;

    @TempDir
    Path tempDir;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE T (ID LONG PRIMARY KEY, NAME STRING)", null);
        BulkBatchCommitter.resetStats();
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void commitsAtEveryBatchBoundaryAndForTheTrailingRows() throws IOException {
        Path file = csv("rows.csv", 2500);
        Object result = database.executeQuery("BULK INSERT T FROM '" + sqlPath(file)
                + "' WITH (BATCH SIZE 1000)", null);
        assertTrue(result.toString().contains("Bulk inserted 2500 rows"), result.toString());
        assertEquals(2500L, count(null));
        assertEquals(3L, BulkBatchCommitter.lastCommitCount());
    }

    @Test
    void largerBatchSizeProducesFewerCommits() throws IOException {
        Path file = csv("large.csv", 25000);
        database.executeQuery("BULK INSERT T FROM '" + sqlPath(file)
                + "' WITH (BATCH SIZE 10000)", null);
        assertEquals(25000L, count(null));
        assertEquals(3L, BulkBatchCommitter.lastCommitCount());
    }

    @Test
    void explicitTransactionKeepsStatementAtomicity() throws IOException {
        Path file = csv("tx.csv", 2500);
        UUID tx = begin();
        database.executeQuery("BULK INSERT T FROM '" + sqlPath(file)
                + "' WITH (BATCH SIZE 1000)", tx);
        assertEquals(0L, BulkBatchCommitter.lastCommitCount());
        assertEquals(2500L, count(tx));
        database.executeQuery("ROLLBACK", tx);
        assertEquals(0L, count(null));
    }

    @Test
    void batchSizeAcceptsUnderscoreAliasAndRejectsInvalidValues() throws IOException {
        Path file = csv("alias.csv", 3);
        database.executeQuery("BULK INSERT T FROM '" + sqlPath(file)
                + "' WITH (BATCH_SIZE 2)", null);
        assertEquals(2L, BulkBatchCommitter.lastCommitCount());
        try {
            database.executeQuery("BULK INSERT T FROM '" + sqlPath(file)
                    + "' WITH (BATCH SIZE -1)", null);
            throw new AssertionError("negative batch size must be rejected");
        } catch (RuntimeException expected) {
            assertTrue(expected.getMessage().contains("BATCH SIZE"), expected.getMessage());
        }
    }

    private Path csv(String name, int rows) throws IOException {
        String content = "ID,NAME\n" + IntStream.rangeClosed(1, rows)
                .mapToObj(i -> i + ",name" + i + "\n")
                .collect(Collectors.joining());
        Path path = tempDir.resolve(name);
        Files.writeString(path, content);
        return path;
    }

    private UUID begin() {
        String result = (String) database.executeQuery("BEGIN", null);
        return UUID.fromString(result.substring("Transaction started: ".length()));
    }

    private long count(UUID tx) {
        List<?> rows = (List<?>) database.executeQuery("SELECT COUNT(*) AS N FROM T", tx);
        return ((Number) ((Map<?, ?>) rows.get(0)).get("N")).longValue();
    }

    private static String sqlPath(Path path) {
        return path.toAbsolutePath().toString().replace('\\', '/');
    }
}
