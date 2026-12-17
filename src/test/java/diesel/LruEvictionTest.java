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
 * Prompt4 #154 acceptance: the result cache honours cache.size and evicts the
 * least-recently-used entry when the limit is reached.
 */
@Tag("query-full")
@ResourceLock(QueryResultCache.ENABLED_KEY)
@ResourceLock(QueryResultCache.SIZE_KEY)
class LruEvictionTest {

    @TempDir
    Path tempDir;

    private Database database;
    private String previousEnabled;
    private String previousSize;

    @BeforeEach
    void setUp() {
        previousEnabled = System.getProperty(QueryResultCache.ENABLED_KEY);
        previousSize = System.getProperty(QueryResultCache.SIZE_KEY);
        System.setProperty(QueryResultCache.ENABLED_KEY, "true");
        System.setProperty(QueryResultCache.SIZE_KEY, "2");
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE CACHE_LRU_T (ID LONG PRIMARY KEY, NAME STRING)", null);
        for (int i = 1; i <= 4; i++) {
            database.executeQuery("INSERT INTO CACHE_LRU_T (ID, NAME) VALUES (" + i + ", 'n" + i + "')", null);
        }
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
        restore(QueryResultCache.ENABLED_KEY, previousEnabled);
        restore(QueryResultCache.SIZE_KEY, previousSize);
    }

    private static void restore(String key, String previous) {
        if (previous == null) {
            System.clearProperty(key);
        } else {
            System.setProperty(key, previous);
        }
    }

    @Test
    void lruEvictionDropsLeastRecentlyUsedEntryAtCapacity() {
        QueryResultCache cache = database.getQueryResultCache();
        assertEquals(2, cache.getMaxSize());

        database.executeQuery("SELECT NAME FROM CACHE_LRU_T WHERE ID = 1", null);
        database.executeQuery("SELECT NAME FROM CACHE_LRU_T WHERE ID = 2", null);
        assertEquals(2, cache.size());
        assertEquals(0, cache.getEvictionCount());

        database.executeQuery("SELECT NAME FROM CACHE_LRU_T WHERE ID = 3", null);
        assertEquals(2, cache.size(), "size must stay at cache.size");
        assertEquals(1, cache.getEvictionCount(), "inserting the third result must evict the LRU entry");

        long missesBefore = cache.getMissCount();
        database.executeQuery("SELECT NAME FROM CACHE_LRU_T WHERE ID = 1", null);
        assertEquals(missesBefore + 1, cache.getMissCount(), "ID=1 was the oldest and must be evicted");

        long hitsBefore = cache.getHitCount();
        database.executeQuery("SELECT NAME FROM CACHE_LRU_T WHERE ID = 3", null);
        assertEquals(hitsBefore + 1, cache.getHitCount(), "ID=3 is still cached and becomes MRU");

        database.executeQuery("SELECT NAME FROM CACHE_LRU_T WHERE ID = 4", null);
        assertEquals(2, cache.size());
        assertTrue(cache.getEvictionCount() >= 2);

        long hitsBeforeLruCheck = cache.getHitCount();
        database.executeQuery("SELECT NAME FROM CACHE_LRU_T WHERE ID = 3", null);
        assertEquals(hitsBeforeLruCheck + 1, cache.getHitCount(),
                "ID=3 was touched recently, so ID=2 must be evicted instead");
    }
}
