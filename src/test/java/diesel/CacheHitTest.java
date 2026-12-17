package diesel;

import diesel.cache.QueryResultCache;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.api.parallel.ResourceLock;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Prompt4 #154 acceptance: repeated identical SELECTs are served from the
 * result cache and the cached execution completes in under 1 ms.
 */
@Tag("query-full")
@Isolated
@ResourceLock(QueryResultCache.ENABLED_KEY)
class CacheHitTest {

    @TempDir
    Path tempDir;

    private Database database;
    private String previousEnabled;

    @BeforeEach
    void setUp() {
        previousEnabled = System.getProperty(QueryResultCache.ENABLED_KEY);
        System.setProperty(QueryResultCache.ENABLED_KEY, "true");
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE CACHE_HIT_T (ID LONG PRIMARY KEY, NAME STRING)", null);
        database.executeQuery("INSERT INTO CACHE_HIT_T (ID, NAME) VALUES (1, 'alpha')", null);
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
    void repeatedSelectIsServedFromResultCacheUnderOneMillisecond() {
        QueryResultCache cache = database.getQueryResultCache();
        long missBaseline = cache.getMissCount();
        long hitBaseline = cache.getHitCount();

        Object first = database.executeQuery("SELECT * FROM CACHE_HIT_T WHERE ID = 1", null);
        assertEquals(missBaseline + 1, cache.getMissCount());
        assertEquals(hitBaseline, cache.getHitCount());

        long bestNanos = Long.MAX_VALUE;
        Object second = null;
        for (int i = 0; i < 5; i++) {
            long start = System.nanoTime();
            second = database.executeQuery("SELECT * FROM CACHE_HIT_T WHERE ID = 1", null);
            bestNanos = Math.min(bestNanos, System.nanoTime() - start);
        }

        assertEquals(rows(first), rows(second));
        assertEquals(missBaseline + 1, cache.getMissCount(), "cached hits must not re-execute");
        assertEquals(hitBaseline + 5, cache.getHitCount());
        assertTrue(bestNanos < 1_000_000L,
                "cached SELECT must return in < 1 ms, best of 5 was " + bestNanos + " ns");
    }

    @Test
    void differentLiteralsDoNotShareAResultCacheEntry() {
        database.executeQuery("INSERT INTO CACHE_HIT_T (ID, NAME) VALUES (2, 'beta')", null);
        QueryResultCache cache = database.getQueryResultCache();
        long missBaseline = cache.getMissCount();

        Object alpha = database.executeQuery("SELECT NAME FROM CACHE_HIT_T WHERE ID = 1", null);
        Object beta = database.executeQuery("SELECT NAME FROM CACHE_HIT_T WHERE ID = 2", null);

        assertEquals(1, rows(alpha).size());
        assertEquals(1, rows(beta).size());
        assertFalse(rows(alpha).equals(rows(beta)), "different literal keys must yield their own rows");
        assertEquals(missBaseline + 2, cache.getMissCount());
        assertEquals(2, cache.size());
    }

    @Test
    void volatileSelectIsNotCached() {
        database.executeQuery("CREATE SEQUENCE cache_hit_seq", null);
        QueryResultCache cache = database.getQueryResultCache();
        long missBaseline = cache.getMissCount();
        long hitBaseline = cache.getHitCount();

        Object first = database.executeQuery("SELECT NEXTVAL('cache_hit_seq') AS n FROM CACHE_HIT_T", null);
        Object second = database.executeQuery("SELECT NEXTVAL('cache_hit_seq') AS n FROM CACHE_HIT_T", null);

        assertEquals(1L, ((Number) rows(first).get(0).values().iterator().next()).longValue());
        assertEquals(2L, ((Number) rows(second).get(0).values().iterator().next()).longValue(),
                "a volatile SELECT must re-execute and not serve a cached sequence value");
        assertEquals(0, cache.size(), "a volatile SELECT must never be cached");
        assertEquals(missBaseline, cache.getMissCount());
        assertEquals(hitBaseline, cache.getHitCount());
    }
}
