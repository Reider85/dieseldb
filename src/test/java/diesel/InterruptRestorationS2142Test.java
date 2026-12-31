package diesel;

import diesel.wal.FsyncPolicy;
import diesel.wal.WALConfig;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * SonarQube S2142: WAL {@code Future.get()} waits must restore the calling
 * thread's interrupt flag when the wait is interrupted, instead of swallowing
 * {@link InterruptedException} inside a generic {@code catch (Exception)}.
 */
@Tag("storage")
class InterruptRestorationS2142Test {

    private Database database;

    @AfterEach
    void tearDown() {
        Thread.interrupted(); // Never leak an interrupt flag to subsequent tests.
        if (database != null) {
            database.close();
            database = null;
        }
    }

    private void openWalDatabase(Path tempDir) {
        Path walDir = tempDir.resolve("wal");
        WALConfig walConfig = WALConfig.of(new WALConfig.Spec(
                walDir, WALConfig.MIN_SEGMENT_SIZE_BYTES, 100_000,
                WALConfig.DISABLED, walDir.resolve("archive"), 0, WALConfig.DISABLED,
                true, FsyncPolicy.GROUP, 200, 64,
                WALConfig.DEFAULT_RECOVERY_CACHE_SIZE_BYTES));
        database = new Database(tempDir.toString(), walConfig);
        assertTrue(database.isWALEnabled());
    }

    @Test
    void interruptedBeginRestoresInterruptFlag(@TempDir Path tempDir) {
        openWalDatabase(tempDir);

        Thread.currentThread().interrupt();
        try {
            assertThrows(TransactionException.class,
                    () -> database.executeQuery("BEGIN TRANSACTION", null));
            assertTrue(Thread.currentThread().isInterrupted(),
                    "BEGIN WAL wait must restore the interrupted status");
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    void interruptedCommitRestoresInterruptFlag(@TempDir Path tempDir) {
        openWalDatabase(tempDir);
        database.executeQuery("CREATE TABLE S2142_T (ID INTEGER)", null);
        database.executeQuery("BEGIN TRANSACTION", null);
        database.executeQuery("INSERT INTO S2142_T (ID) VALUES (1)", null);

        Thread.currentThread().interrupt();
        try {
            assertThrows(TransactionException.class,
                    () -> database.executeQuery("COMMIT", null));
            assertTrue(Thread.currentThread().isInterrupted(),
                    "COMMIT WAL wait must restore the interrupted status");
        } finally {
            Thread.interrupted();
        }
    }
}
