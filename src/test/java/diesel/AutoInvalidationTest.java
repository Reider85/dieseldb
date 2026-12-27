package diesel;

import diesel.cache.QueryResultCache;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.ResourceLock;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantReadWriteLock;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Prompt4 #154 acceptance: INSERT/UPDATE/DELETE on a table mark that table's
 * cached results stale while unrelated tables keep their entries.
 */
@Tag("query-full")
@ResourceLock(QueryResultCache.ENABLED_KEY)
class AutoInvalidationTest {

    @TempDir
    Path tempDir;

    private Database database;
    private String previousEnabled;

    @BeforeEach
    void setUp() {
        previousEnabled = System.getProperty(QueryResultCache.ENABLED_KEY);
        System.setProperty(QueryResultCache.ENABLED_KEY, "true");
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE CACHE_INV_A (ID LONG PRIMARY KEY, NAME STRING)", null);
        database.executeQuery("CREATE TABLE CACHE_INV_B (ID LONG PRIMARY KEY, NAME STRING)", null);
        database.executeQuery("INSERT INTO CACHE_INV_A (ID, NAME) VALUES (1, 'a1')", null);
        database.executeQuery("INSERT INTO CACHE_INV_B (ID, NAME) VALUES (1, 'b1')", null);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
        if (previousEnabled == null) {
            System.clearProperty(QueryResultCache.ENABLED_KEY);
        } else {
            System.setProperty(QueryResultCache.ENABLED_KEY, previousEnabled);
        }
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> rows(Object result) {
        return (List<Map<String, Object>>) result;
    }

    @Test
    void insertMarksTableEntriesStale() {
        QueryResultCache cache = database.getQueryResultCache();
        database.executeQuery("SELECT * FROM CACHE_INV_A", null);
        database.executeQuery("SELECT * FROM CACHE_INV_A", null);
        long hitBefore = cache.getHitCount();
        assertEquals(1, cache.size(), "one table result should be cached");

        database.executeQuery("INSERT INTO CACHE_INV_A (ID, NAME) VALUES (2, 'a2')", null);
        assertEquals(0, cache.size(), "INSERT must drop the table's cached results");

        Object after = database.executeQuery("SELECT * FROM CACHE_INV_A", null);
        assertEquals(2, rows(after).size(), "post-DML SELECT must re-execute and see the new row");
        assertEquals(hitBefore, cache.getHitCount(), "the post-DML SELECT must be a miss, not a stale hit");
    }

    @Test
    void updateAndDeleteInvalidateTableEntries() {
        QueryResultCache cache = database.getQueryResultCache();
        database.executeQuery("SELECT * FROM CACHE_INV_A", null);
        database.executeQuery("SELECT * FROM CACHE_INV_A", null);
        assertEquals(1, cache.getHitCount());

        database.executeQuery("UPDATE CACHE_INV_A SET NAME = 'a1-updated' WHERE ID = 1", null);
        Object afterUpdate = database.executeQuery("SELECT * FROM CACHE_INV_A", null);
        assertEquals("a1-updated", rows(afterUpdate).get(0).get("NAME"));

        database.executeQuery("SELECT * FROM CACHE_INV_A", null);
        database.executeQuery("DELETE FROM CACHE_INV_A WHERE ID = 1", null);
        Object afterDelete = database.executeQuery("SELECT * FROM CACHE_INV_A", null);
        assertEquals(0, rows(afterDelete).size(), "DELETE must invalidate the cached result");
    }

    @Test
    void dmlOnOtherTableKeepsUnrelatedEntries() {
        QueryResultCache cache = database.getQueryResultCache();
        database.executeQuery("SELECT * FROM CACHE_INV_B", null);
        database.executeQuery("SELECT * FROM CACHE_INV_B", null);
        long hitsAfterWarmup = cache.getHitCount();

        database.executeQuery("INSERT INTO CACHE_INV_A (ID, NAME) VALUES (2, 'a2')", null);
        assertEquals(1, cache.size(), "DML on A must not drop B's cached result");

        database.executeQuery("SELECT * FROM CACHE_INV_B", null);
        assertEquals(hitsAfterWarmup + 1, cache.getHitCount(), "B must still be served from cache");
    }

    @Test
    void overlappingSelectDoesNotLeaveStaleCacheEntryAfterInsert() throws Exception {
        database.executeQuery("CREATE TABLE CACHE_RACE_T (ID LONG PRIMARY KEY)", null);
        database.executeQuery("CREATE TABLE CACHE_RACE_GATE (ID LONG PRIMARY KEY)", null);
        database.executeQuery("CREATE TRIGGER trg_cache_race_gate BEFORE INSERT ON CACHE_RACE_T "
                + "FOR EACH ROW EXECUTE INSERT INTO CACHE_RACE_GATE (ID) VALUES (1) ON CONFLICT DO NOTHING", null);

        ReentrantReadWriteLock gateLock = database.getTable("CACHE_RACE_GATE").getTableLock();
        ExecutorService executor = Executors.newSingleThreadExecutor();
        gateLock.writeLock().lock();
        Future<?> insertFuture = executor.submit(
                () -> database.executeQuery("INSERT INTO CACHE_RACE_T (ID) VALUES (1)", null));
        try {
            assertTrue(TestWaitHelper.waitForConditionWithin(gateLock::hasQueuedThreads,
                            java.time.Duration.ofSeconds(5)),
                    "INSERT did not reach the BEFORE INSERT trigger");
            // The DML already ran its pre-invalidation and is paused before the row
            // is inserted, so this SELECT sees zero rows and caches that result.
            assertEquals(0, rows(database.executeQuery("SELECT * FROM CACHE_RACE_T", null)).size());
            gateLock.writeLock().unlock();
            insertFuture.get(5, TimeUnit.SECONDS);
            assertEquals(1, rows(database.executeQuery("SELECT * FROM CACHE_RACE_T", null)).size(),
                    "post-DML SELECT must not be served the empty result cached during INSERT");
        } finally {
            if (gateLock.writeLock().isHeldByCurrentThread()) {
                gateLock.writeLock().unlock();
            }
            executor.shutdown();
            try {
                if (!executor.awaitTermination(5, TimeUnit.SECONDS)) {
                    executor.shutdownNow();
                }
            } catch (InterruptedException e) {
                executor.shutdownNow();
                Thread.currentThread().interrupt();
            }
        }
    }
}
