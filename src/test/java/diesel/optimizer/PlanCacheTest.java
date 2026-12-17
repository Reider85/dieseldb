package diesel.optimizer;

import diesel.Database;
import diesel.Table;
import diesel.cache.QueryResultCache;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("query-full")
@Isolated
class PlanCacheTest {
    @TempDir
    Path tempDir;
    private Database database;
    private String previousResultCacheEnabled;

    @BeforeEach
    void setUp() {
        // This class asserts plan-cache hit/miss counters; disable the SELECT
        // result cache (prompt4 #154) so repeated SELECTs still reach the planner.
        previousResultCacheEnabled = System.getProperty(QueryResultCache.ENABLED_KEY);
        System.setProperty(QueryResultCache.ENABLED_KEY, "false");
        database = new Database(tempDir.toString());
        Map<String, Class<?>> types = new HashMap<>();
        types.put("ID", Long.class);
        types.put("NAME", String.class);
        database.createTable("PLAN_CACHE_T", List.of("ID", "NAME"), types, null);
        Table table = database.getTable("PLAN_CACHE_T");
        List<Map<String, Object>> rows = new ArrayList<>();
        for (int i = 1; i <= 200; i++) {
            rows.add(Map.of("ID", (long) i, "NAME", "N" + i));
        }
        table.bulkInsert(rows);
        database.executeQuery("ANALYZE TABLE PLAN_CACHE_T", null);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
        if (previousResultCacheEnabled == null) {
            System.clearProperty(QueryResultCache.ENABLED_KEY);
        } else {
            System.setProperty(QueryResultCache.ENABLED_KEY, previousResultCacheEnabled);
        }
    }

    @Test
    void keyCombinesNormalizedSqlLiteralsAndStatisticsVersion() {
        PlanCacheKey first = PlanCacheKey.of("SELECT * FROM T WHERE ID = ?", List.of("5"), 7L);
        PlanCacheKey same = PlanCacheKey.of("SELECT * FROM T WHERE ID = ?", List.of("5"), 7L);
        PlanCacheKey otherLiterals = PlanCacheKey.of("SELECT * FROM T WHERE ID = ?", List.of("6"), 7L);
        PlanCacheKey otherVersion = PlanCacheKey.of("SELECT * FROM T WHERE ID = ?", List.of("5"), 8L);
        assertEquals(first, same);
        assertNotEquals(first, otherLiterals);
        assertNotEquals(first, otherVersion);
        assertEquals(7L, first.getStatsVersion());
    }

    @Test
    void repeatedQueryIsServedFromPlanCache() {
        String sql = "SELECT NAME FROM PLAN_CACHE_T WHERE ID = 5";
        long missesBefore = database.getPlanCache().getMissCount();
        long hitsBefore = database.getPlanCache().getHitCount();
        database.executeQuery(sql, null);
        database.executeQuery(sql, null);
        assertTrue(database.getPlanCache().getHitCount() > hitsBefore,
                database.getPlanCache().getSummary());
        assertEquals(missesBefore + 1, database.getPlanCache().getMissCount(),
                database.getPlanCache().getSummary());
        assertNotNull(database.getPlanCache().get(PlanCacheKey.of(
                "SELECT NAME FROM PLAN_CACHE_T WHERE ID = ?", List.of("5"),
                StatisticsCollector.currentVersion())));
    }

    @Test
    void analyzeInvalidatesCachedPlans() {
        String sql = "SELECT NAME FROM PLAN_CACHE_T WHERE ID = 7";
        database.executeQuery(sql, null);
        long versionBefore = StatisticsCollector.currentVersion();
        long missesBefore = database.getPlanCache().getMissCount();
        database.executeQuery("ANALYZE TABLE PLAN_CACHE_T", null);
        assertTrue(StatisticsCollector.currentVersion() > versionBefore);
        assertEquals(0, database.getPlanCache().size());
        database.executeQuery(sql, null);
        assertEquals(missesBefore + 1, database.getPlanCache().getMissCount(),
                database.getPlanCache().getSummary());
    }

    @Test
    void cacheLookupIsFasterThanTenthOfAMillisecond() {
        PlanCache cache = new PlanCache(8);
        PlanCacheKey key = PlanCacheKey.of("SELECT ?", List.of("1"), 1L);
        cache.put(key, new PlanDecision("T", new SeqScanPath("T", 10L, 1.0, 1.0, 0.01), false, 1L, "io=1"));
        long start = System.nanoTime();
        for (int i = 0; i < 1000; i++) {
            assertNotNull(cache.get(key));
        }
        long averageNanos = (System.nanoTime() - start) / 1000;
        assertTrue(averageNanos < 100_000L, "average lookup was " + averageNanos + " ns");
    }
}
