package diesel;

import diesel.wal.FsyncPolicy;
import diesel.wal.WALConfig;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** prompt4 #151: WAL TRUNCATE redo/undo across a simulated crash. */
@Tag("query")
class TruncateRecoveryTest {

    @TempDir
    Path tempDir;

    private Path dataDir;
    private Path walDir;
    private WALConfig walConfig;
    private Database database;

    @BeforeEach
    void setUp() throws IOException {
        dataDir = tempDir.resolve("data");
        walDir = tempDir.resolve("wal");
        Files.createDirectories(dataDir);
        Files.createDirectories(walDir);
        walConfig = WALConfig.of(new WALConfig.Spec(walDir, WALConfig.MIN_SEGMENT_SIZE_BYTES, 100_000,
                WALConfig.DISABLED, walDir.resolve("archive"), 0, WALConfig.DISABLED,
                true, FsyncPolicy.NONE, 5, 64, WALConfig.DEFAULT_RECOVERY_CACHE_SIZE_BYTES));
        database = new Database(dataDir.toString(), walConfig);
        database.executeQuery("CREATE TABLE TR_REC (ID LONG PRIMARY KEY, NAME STRING)", null);
        database.executeQuery("INSERT INTO TR_REC (ID, NAME) VALUES (1, 'a')", null);
        database.executeQuery("INSERT INTO TR_REC (ID, NAME) VALUES (2, 'b')", null);
        database.getTable("TR_REC").saveToFile("TR_REC");
        database.getTable("TR_REC").saveToSerializedFile("TR_REC");
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            try {
                database.close();
            } catch (RuntimeException ignored) {
                // already crash-closed
            }
        }
    }

    private UUID begin() {
        String result = (String) database.executeQuery("BEGIN", null);
        return UUID.fromString(result.substring("Transaction started: ".length()));
    }

    @SuppressWarnings("unchecked")
    private long count(Database db) {
        List<Map<String, Object>> rows = (List<Map<String, Object>>) db.executeQuery(
                "SELECT COUNT(*) FROM TR_REC", null);
        return ((Number) rows.get(0).values().iterator().next()).longValue();
    }

    private Database reopen() {
        database.closeForCrashSimulation();
        database = null;
        Database recovered = new Database(dataDir.toString(), walConfig);
        recovered.loadTablesFromDisk();
        recovered.runRecovery();
        return recovered;
    }

    @Test
    void committedTruncateIsRedoneWhenTheDataFileStillHasRows() {
        List<Map<String, Object>> originalRows = new ArrayList<>(
                database.getTable("TR_REC").getRows());
        UUID tx = begin();
        database.executeQuery("TRUNCATE TABLE TR_REC", tx);
        database.executeQuery("COMMIT", tx);

        Table table = database.getTable("TR_REC");
        table.replaceRowsAtomically(originalRows);
        table.saveToFile("TR_REC");
        table.saveToSerializedFile("TR_REC");
        assertEquals(2, table.getRawRowCount(), "stale data file before the crash");

        Database recovered = reopen();
        try {
            assertEquals(0, count(recovered), "redo must re-apply the committed TRUNCATE");
        } finally {
            recovered.close();
        }
    }

    @Test
    void uncommittedTruncateIsUndoneAfterCrash() {
        UUID tx = begin();
        database.executeQuery("TRUNCATE TABLE TR_REC", tx);
        assertEquals(0, count(database));

        Database recovered = reopen();
        try {
            assertEquals(2, count(recovered), "undo must restore rows truncated by an active tx");
            assertEquals(2, recovered.getTable("TR_REC").getRawRowCount());
        } finally {
            recovered.close();
        }
    }
}
