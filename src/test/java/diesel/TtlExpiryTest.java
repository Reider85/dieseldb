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
import java.util.concurrent.TimeUnit;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Prompt4 #154 acceptance: after cache.ttl.seconds elapses the entry is a miss
 * and the query executes again.
 */
@Tag("query-full")
@Isolated
@ResourceLock(QueryResultCache.ENABLED_KEY)
@ResourceLock(QueryResultCache.TTL_SECONDS_KEY)
class TtlExpiryTest {

    @TempDir
    Path tempDir;

    private Database database;
    private String previousEnabled;
    private String previousTtl;

    @BeforeEach
    void setUp() {
        previousEnabled = System.getProperty(QueryResultCache.ENABLED_KEY);
        previousTtl = System.getProperty(QueryResultCache.TTL_SECONDS_KEY);
        System.setProperty(QueryResultCache.ENABLED_KEY, "true");
        System.setProperty(QueryResultCache.TTL_SECONDS_KEY, "1");
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE CACHE_TTL_T (ID LONG PRIMARY KEY, NAME STRING)", null);
        database.executeQuery("INSERT INTO CACHE_TTL_T (ID, NAME) VALUES (1, 't1')", null);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
        restore(QueryResultCache.ENABLED_KEY, previousEnabled);
        restore(QueryResultCache.TTL_SECONDS_KEY, previousTtl);
    }

    private static void restore(String key, String previous) {
        if (previous == null) {
            System.clearProperty(key);
        } else {
            System.setProperty(key, previous);
        }
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> rows(Object result) {
        return (List<Map<String, Object>>) result;
    }

    @Test
    void ttlExpiryForcesMissAndNewExecution() {
        QueryResultCache cache = database.getQueryResultCache();
        assertEquals(1L, cache.getTtlSeconds());

        database.executeQuery("SELECT * FROM CACHE_TTL_T WHERE ID = 1", null);
        long missAfterFirstRun = cache.getMissCount();
        database.executeQuery("SELECT * FROM CACHE_TTL_T WHERE ID = 1", null);
        assertEquals(missAfterFirstRun, cache.getMissCount(), "second query inside TTL is a hit");
        assertTrue(cache.getHitCount() >= 1);

        // DML drops the entry; repopulate and confirm it is a hit inside the TTL.
        database.executeQuery("UPDATE CACHE_TTL_T SET NAME = 't1-new' WHERE ID = 1", null);
        database.executeQuery("SELECT * FROM CACHE_TTL_T WHERE ID = 1", null);
        long missesAfterRefresh = cache.getMissCount();
        database.executeQuery("SELECT * FROM CACHE_TTL_T WHERE ID = 1", null);
        assertEquals(missesAfterRefresh, cache.getMissCount(), "freshly repopulated entry must hit");

        // Poll until the 1-second TTL expires: the first SELECT after expiry is a miss.
        await().atMost(5, TimeUnit.SECONDS).until(() -> {
            database.executeQuery("SELECT * FROM CACHE_TTL_T WHERE ID = 1", null);
            return cache.getMissCount() > missesAfterRefresh;
        });

        assertEquals("t1-new",
                rows(database.executeQuery("SELECT * FROM CACHE_TTL_T WHERE ID = 1", null)).get(0).get("NAME"));
    }
}
