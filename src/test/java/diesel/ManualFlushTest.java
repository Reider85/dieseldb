package diesel;

import diesel.cache.QueryResultCache;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.ResourceLock;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Prompt4 #154 acceptance: FLUSH CACHE table_name clears that table's entries,
 * FLUSH CACHE clears the whole result cache.
 */
@Tag("query-full")
@ResourceLock(QueryResultCache.ENABLED_KEY)
class ManualFlushTest {

    @TempDir
    Path tempDir;

    private Database database;
    private String previousEnabled;

    @BeforeEach
    void setUp() {
        previousEnabled = System.getProperty(QueryResultCache.ENABLED_KEY);
        System.setProperty(QueryResultCache.ENABLED_KEY, "true");
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE CACHE_FLUSH_T1 (ID LONG PRIMARY KEY, NAME STRING)", null);
        database.executeQuery("CREATE TABLE CACHE_FLUSH_T2 (ID LONG PRIMARY KEY, NAME STRING)", null);
        database.executeQuery("INSERT INTO CACHE_FLUSH_T1 (ID, NAME) VALUES (1, 'x')", null);
        database.executeQuery("INSERT INTO CACHE_FLUSH_T2 (ID, NAME) VALUES (1, 'y')", null);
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

    @Test
    void flushCacheTableDropsOnlyThatTablesEntries() {
        QueryResultCache cache = database.getQueryResultCache();
        database.executeQuery("SELECT * FROM CACHE_FLUSH_T1", null);
        database.executeQuery("SELECT * FROM CACHE_FLUSH_T2", null);
        database.executeQuery("SELECT * FROM CACHE_FLUSH_T1", null);
        database.executeQuery("SELECT * FROM CACHE_FLUSH_T2", null);
        assertEquals(2, cache.size());

        Object result = database.executeQuery("FLUSH CACHE CACHE_FLUSH_T1", null);
        assertTrue(String.valueOf(result).contains("CACHE_FLUSH_T1"), String.valueOf(result));
        assertEquals(1, cache.size(), "only T1's entry should be dropped");

        long t1Misses = cache.getMissCount();
        database.executeQuery("SELECT * FROM CACHE_FLUSH_T1", null);
        assertEquals(t1Misses + 1, cache.getMissCount(), "T1 must miss after the table flush");

        long t2Hits = cache.getHitCount();
        database.executeQuery("SELECT * FROM CACHE_FLUSH_T2", null);
        assertEquals(t2Hits + 1, cache.getHitCount(), "T2 must still be cached");
    }

    @Test
    void flushCacheWithoutTableDropsEverything() {
        QueryResultCache cache = database.getQueryResultCache();
        database.executeQuery("SELECT * FROM CACHE_FLUSH_T1", null);
        database.executeQuery("SELECT * FROM CACHE_FLUSH_T2", null);
        assertEquals(2, cache.size());

        Object result = database.executeQuery("FLUSH CACHE", null);
        assertTrue(String.valueOf(result).contains("flushed"), String.valueOf(result));
        assertEquals(0, cache.size());

        long misses = cache.getMissCount();
        database.executeQuery("SELECT * FROM CACHE_FLUSH_T1", null);
        database.executeQuery("SELECT * FROM CACHE_FLUSH_T2", null);
        assertEquals(misses + 2, cache.getMissCount(), "both tables must miss after a full flush");

        database.executeQuery("SELECT * FROM CACHE_FLUSH_T1", null);
        database.executeQuery("SELECT * FROM CACHE_FLUSH_T2", null);
        assertEquals(2, cache.size());
        database.executeQuery("FLUSH CACHE TABLE CACHE_FLUSH_T1;", null);
        assertEquals(1, cache.size(), "FLUSH CACHE TABLE <name> form and trailing ; must be accepted");
    }
}
