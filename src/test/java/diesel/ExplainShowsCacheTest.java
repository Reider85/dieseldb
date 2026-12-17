package diesel;

import diesel.cache.QueryResultCache;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.ResourceLock;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Prompt4 #154 acceptance: EXPLAIN VERBOSE / EXPLAIN ANALYZE show the result
 * cache hit/miss counters (plain EXPLAIN stays unchanged).
 */
@Tag("query-full")
@ResourceLock(QueryResultCache.ENABLED_KEY)
class ExplainShowsCacheTest {

    @TempDir
    Path tempDir;

    private Database database;
    private String previousEnabled;

    @BeforeEach
    void setUp() {
        previousEnabled = System.getProperty(QueryResultCache.ENABLED_KEY);
        System.setProperty(QueryResultCache.ENABLED_KEY, "true");
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE EXPLAIN_CACHE_T (ID LONG PRIMARY KEY, NAME STRING)", null);
        database.executeQuery("INSERT INTO EXPLAIN_CACHE_T (ID, NAME) VALUES (1, 'e1')", null);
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
    void verboseExplainShowsCacheHitsAndMisses() {
        database.executeQuery("SELECT * FROM EXPLAIN_CACHE_T WHERE ID = 1", null);
        database.executeQuery("SELECT * FROM EXPLAIN_CACHE_T WHERE ID = 1", null);
        QueryResultCache cache = database.getQueryResultCache();

        String verbose = (String) database.executeQuery(
                "EXPLAIN VERBOSE SELECT * FROM EXPLAIN_CACHE_T WHERE ID = 1", null);
        assertTrue(verbose.contains("Query result cache: hits=" + cache.getHitCount()
                + ", misses=" + cache.getMissCount()), verbose);
        assertTrue(verbose.contains("hits=1, misses=1"), verbose);

        String analyze = (String) database.executeQuery(
                "EXPLAIN ANALYZE SELECT * FROM EXPLAIN_CACHE_T WHERE ID = 1", null);
        assertTrue(analyze.contains("Query result cache: hits=1, misses=1"), analyze);
    }

    @Test
    void plainExplainDoesNotShowResultCacheLine() {
        database.executeQuery("SELECT * FROM EXPLAIN_CACHE_T", null);
        String plain = (String) database.executeQuery("EXPLAIN SELECT * FROM EXPLAIN_CACHE_T", null);
        assertFalse(plain.contains("Query result cache"), plain);
    }
}
