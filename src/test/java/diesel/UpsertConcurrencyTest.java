package diesel;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("concurrency")
@Isolated
class UpsertConcurrencyTest {

    private static final int WRITERS = 100;

    private Database database;

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void hundredParallelUpsertsOnSameKeyProduceOneInsertAndNinetyNineUpdates(@TempDir Path tempDir)
            throws Exception {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE upsert_race (id LONG PRIMARY KEY, hits LONG)", null);

        ExecutorService pool = Executors.newFixedThreadPool(20);
        CountDownLatch start = new CountDownLatch(1);
        List<Throwable> failures = new ArrayList<>();
        try {
            for (int i = 0; i < WRITERS; i++) {
                pool.submit(() -> {
                    try {
                        start.await();
                        database.executeQuery(
                                "INSERT INTO upsert_race (id, hits) VALUES (1, 0) "
                                        + "ON CONFLICT (id) DO UPDATE SET hits = hits + 1",
                                null);
                    } catch (Throwable t) {
                        synchronized (failures) {
                            failures.add(t);
                        }
                    }
                });
            }
            start.countDown();
            pool.shutdown();
            assertTrue(pool.awaitTermination(2, TimeUnit.MINUTES), "UPSERTs must finish in time");
        } finally {
            pool.shutdownNow();
        }

        assertTrue(failures.isEmpty(), "parallel UPSERTs must not fail: " + failures);
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows =
                (List<Map<String, Object>>) database.executeQuery("SELECT * FROM upsert_race", null);
        assertEquals(1, rows.size());
        assertEquals(WRITERS - 1L, ((Number) rows.get(0).get("hits")).longValue());
    }
}
