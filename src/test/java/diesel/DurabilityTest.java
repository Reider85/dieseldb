package diesel;

import diesel.benchmarks.tpcc.TpcCConfig;
import diesel.benchmarks.tpcc.TpcCWorkload;
import diesel.wal.FsyncPolicy;
import diesel.wal.WALConfig;
import org.junit.jupiter.api.AfterEach;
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
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Durability acceptance test for prompt4 #139: committed TPC-C orders survive
 * a simulated kill -9 and are restored by ARIES recovery. Lives in package
 * {@code diesel} because crash simulation is package-private on {@link Database}.
 */
@Tag("perf")
class DurabilityTest {

    private Database database;

    @AfterEach
    void tearDown() {
        if (database != null) {
            try {
                database.close();
            } catch (RuntimeException ignored) {
                // A crash-simulated instance is already closed.
            }
            database = null;
        }
    }

    @Test
    void committedOrdersSurviveKillAndRecovery(@TempDir Path tempDir) throws IOException {
        Path dataDir = tempDir.resolve("data");
        Path walDir = tempDir.resolve("wal");
        Files.createDirectories(dataDir);
        Files.createDirectories(walDir);
        WALConfig walConfig = walConfig(walDir);

        database = new Database(dataDir.toString(), walConfig);
        TpcCWorkload workload = new TpcCWorkload(database, TpcCConfig.ci());
        workload.createSchema();
        workload.loadData();
        database.saveTablesToDisk();

        int committed = 20;
        for (int i = 1; i <= committed; i++) {
            commitDurableOrder(i);
        }

        database.closeForCrashSimulation();
        database = null;

        Database recovered = new Database(dataDir.toString(), walConfig);
        try {
            recovered.loadTablesFromDisk();
            recovered.runRecovery();

            assertEquals(committed, countDurable(recovered),
                    "every committed New-Order must be present after recovery");
            var result = recovered.getRecoveryManager().getLastResult();
            assertTrue(result.getCommittedTxidCount() >= committed,
                    "the WAL must replay all committed transactions");
        } finally {
            recovered.close();
        }
    }

    private void commitDurableOrder(int index) {
        UUID tx = database.beginTransaction(IsolationLevel.READ_COMMITTED);
        long id = 1_000_000L + index;
        database.executeQuery("INSERT INTO TPCC_ORDERS (O_ID, O_W_ID, O_D_ID, O_C_ID, "
                + "O_LOCAL_ID, O_ENTRY_D, O_CARRIER_ID, O_OL_CNT, O_ALL_LOCAL) VALUES ("
                + id + ", 1, 1, 1, " + id + ", 'durable-" + index + "', 0, 1, 1)", tx);
        database.executeQuery("COMMIT", tx);
    }

    @SuppressWarnings("unchecked")
    private static long countDurable(Database db) {
        List<Map<String, Object>> rows =
                (List<Map<String, Object>>) db.executeQuery("SELECT O_ENTRY_D FROM TPCC_ORDERS", null);
        return rows.stream()
                .flatMap(row -> row.values().stream())
                .filter(value -> String.valueOf(value).startsWith("durable-"))
                .count();
    }

    private static WALConfig walConfig(Path walDir) {
        return WALConfig.of(new WALConfig.Spec(walDir, WALConfig.MIN_SEGMENT_SIZE_BYTES, 100_000,
                WALConfig.DISABLED, walDir.resolve("archive"), 0, WALConfig.DISABLED,
                true, FsyncPolicy.NONE, 5, 64, WALConfig.DEFAULT_RECOVERY_CACHE_SIZE_BYTES));
    }
}
