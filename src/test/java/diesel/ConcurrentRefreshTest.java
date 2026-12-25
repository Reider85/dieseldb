package diesel;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("query")
@Isolated
class ConcurrentRefreshTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE MV_CONC_SRC (id LONG, val LONG)", null);
        for (int i = 1; i <= 3; i++) {
            database.executeQuery("INSERT INTO MV_CONC_SRC (id, val) VALUES (" + i + ", " + (i * 10) + ")", null);
        }
        database.executeQuery("CREATE MATERIALIZED VIEW MV_CONC AS SELECT id, val FROM MV_CONC_SRC", null);
    }

    @AfterEach
    void tearDown() {
        System.clearProperty("diesel.mv.refresh.delay.ms");
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void readersAreNotBlockedDuringConcurrentRefresh() throws Exception {
        database.executeQuery("INSERT INTO MV_CONC_SRC (id, val) VALUES (4, 40)", null);
        System.setProperty("diesel.mv.refresh.delay.ms", "1500");
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Future<Object> refresh = executor.submit(() ->
                    database.executeQuery("REFRESH MATERIALIZED VIEW MV_CONC CONCURRENTLY", null));
            // Ensure REFRESH CONCURRENTLY is inside its injected 1500ms delay window.
            TestWaits.sleepForTiming(500);

            long start = System.nanoTime();
            List<Map<String, Object>> rows = select("SELECT id FROM MV_CONC WHERE id = 1");
            long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
            assertEquals(1, rows.size());
            assertTrue(elapsedMs < 1_000, "SELECT was blocked by REFRESH CONCURRENTLY for " + elapsedMs + " ms");

            refresh.get(15, TimeUnit.SECONDS);
            assertEquals(4, select("SELECT id FROM MV_CONC").size());
        } finally {
            executor.shutdownNow();
            System.clearProperty("diesel.mv.refresh.delay.ms");
        }
    }

    @Test
    void concurrentRefreshUsesDeltaPath() {
        database.executeQuery("INSERT INTO MV_CONC_SRC (id, val) VALUES (4, 40)", null);
        Object result = database.executeQuery("REFRESH MATERIALIZED VIEW MV_CONC CONCURRENTLY", null);
        assertTrue(result.toString().contains("incrementally"), "Got: " + result);
        assertEquals(4, select("SELECT id FROM MV_CONC").size());
    }

    @Test
    void concurrentRefreshWithNoDeltaStillPublishesFreshRows() {
        database.executeQuery("DELETE FROM MV_CONC_SRC WHERE id = 3", null);
        database.executeQuery("REFRESH MATERIALIZED VIEW MV_CONC CONCURRENTLY", null);
        assertEquals(2, select("SELECT id FROM MV_CONC").size());
        assertEquals(0, select("SELECT id FROM MV_CONC WHERE id = 3").size());
    }

    private List<Map<String, Object>> select(String sql) {
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows = (List<Map<String, Object>>) database.executeQuery(sql, null);
        return rows;
    }
}
