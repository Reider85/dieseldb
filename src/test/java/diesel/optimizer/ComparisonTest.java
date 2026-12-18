package diesel.optimizer;

import static org.junit.jupiter.api.Assertions.assertTrue;

import diesel.Database;
import diesel.Table;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.api.parallel.ResourceLock;

/** Prompt4 #131: ten mismatched-cardinality joins, adaptive feedback vs non-adaptive. */
@Tag("perf")
@Isolated
@ResourceLock("plan_feedback.enabled")
@ResourceLock("runtime_stats.auto_analyze.enabled")
@ResourceLock("cache.enabled")
class ComparisonTest {

    private static final String SMALL = "PF_SMALL";
    private static final String BIG = "PF_BIG";
    private static final int BIG_ROWS = 200_000;
    private static final int QUERIES = 10;
    private static final int WARMUP_ROUNDS = 2;
    private static final int MEASURED_ROUNDS = 5;

    @TempDir
    Path tempDir;

    private String previousFeedbackSetting;
    private String previousAutoAnalyzeSetting;
    private String previousCacheSetting;
    private Database adaptive;
    private Database plain;

    @BeforeEach
    void setUp() {
        previousFeedbackSetting = System.getProperty("plan_feedback.enabled");
        previousAutoAnalyzeSetting = System.getProperty("runtime_stats.auto_analyze.enabled");
        previousCacheSetting = System.getProperty("cache.enabled");
        System.setProperty("runtime_stats.auto_analyze.enabled", "false");
        // Prompt4 #154: the SELECT result cache would serve repeated benchmark
        // queries from memory, collapsing both plans to ~0 ms.
        System.setProperty("cache.enabled", "false");
    }

    @AfterEach
    void tearDown() {
        if (adaptive != null) {
            adaptive.close();
            adaptive = null;
        }
        if (plain != null) {
            plain.close();
            plain = null;
        }
        if (previousFeedbackSetting == null) {
            System.clearProperty("plan_feedback.enabled");
        } else {
            System.setProperty("plan_feedback.enabled", previousFeedbackSetting);
        }
        if (previousAutoAnalyzeSetting == null) {
            System.clearProperty("runtime_stats.auto_analyze.enabled");
        } else {
            System.setProperty("runtime_stats.auto_analyze.enabled", previousAutoAnalyzeSetting);
        }
        if (previousCacheSetting == null) {
            System.clearProperty("cache.enabled");
        } else {
            System.setProperty("cache.enabled", previousCacheSetting);
        }
    }

    @Test
    void adaptiveFeedbackIsAtLeastThirtyPercentFasterThanNonAdaptive() {
        System.setProperty("plan_feedback.enabled", "true");
        adaptive = createDatabase("adaptive");
        String priming = (String) adaptive.executeQuery("EXPLAIN ANALYZE " + query(5), null);
        assertTrue(priming.contains("join-build " + BIG + ": estimated rows=1000, actual rows=200000"), priming);

        String adaptivePlan = (String) adaptive.executeQuery("EXPLAIN ANALYZE " + query(5), null);
        assertTrue(adaptivePlan.contains("adaptive join: build rows=10000, threshold=10000, algorithm=NESTED_LOOP, switched=true"),
                adaptivePlan);

        System.setProperty("plan_feedback.enabled", "false");
        plain = createDatabase("plain");
        String plainPlan = (String) plain.executeQuery("EXPLAIN " + query(5), null);
        assertTrue(plainPlan.contains("Hash Join"), plainPlan);

        for (int i = 0; i < WARMUP_ROUNDS; i++) {
            runBatch(adaptive);
            runBatch(plain);
        }
        long[] adaptiveTimes = new long[MEASURED_ROUNDS];
        long[] plainTimes = new long[MEASURED_ROUNDS];
        for (int i = 0; i < MEASURED_ROUNDS; i++) {
            adaptiveTimes[i] = runBatch(adaptive);
            plainTimes[i] = runBatch(plain);
        }
        Arrays.sort(adaptiveTimes);
        Arrays.sort(plainTimes);
        long adaptiveMedian = adaptiveTimes[MEASURED_ROUNDS / 2];
        long plainMedian = plainTimes[MEASURED_ROUNDS / 2];

        assertTrue(plainMedian >= adaptiveMedian * 1.30,
                String.format(Locale.ROOT,
                        "expected >=30%% speedup, adaptive=%d ms, plain=%d ms (ratio %.2f)",
                        adaptiveMedian / 1_000_000, plainMedian / 1_000_000,
                        (double) plainMedian / adaptiveMedian));
    }

    private static String query(int k) {
        return "SELECT COUNT(*) FROM " + SMALL + " JOIN " + BIG + " ON " + SMALL + ".ID = " + BIG + ".ID"
                + " WHERE " + BIG + ".VAL = " + k;
    }

    private static long runBatch(Database database) {
        long start = System.nanoTime();
        for (int k = 1; k <= QUERIES; k++) {
            database.executeQuery(query(k), null);
        }
        return System.nanoTime() - start;
    }

    private Database createDatabase(String child) {
        Path dir = tempDir.resolve(child);
        dir.toFile().mkdirs();
        Database database = new Database(dir.toString());

        Map<String, Class<?>> smallTypes = new HashMap<>();
        smallTypes.put("ID", Long.class);
        smallTypes.put("VAL", Integer.class);
        database.createTable(SMALL, List.of("ID", "VAL"), smallTypes, null);
        List<Map<String, Object>> smallRows = new ArrayList<>(QUERIES);
        for (int i = 1; i <= QUERIES; i++) {
            smallRows.add(Map.of("ID", (long) i, "VAL", i));
        }
        database.getTable(SMALL).bulkInsert(smallRows);

        Map<String, Class<?>> bigTypes = new HashMap<>();
        bigTypes.put("ID", Long.class);
        bigTypes.put("VAL", Integer.class);
        database.createTable(BIG, List.of("ID", "VAL"), bigTypes, null);
        Table big = database.getTable(BIG);
        List<Map<String, Object>> seed = new ArrayList<>(1_000);
        for (int i = 1; i <= 1_000; i++) {
            seed.add(Map.of("ID", (long) i, "VAL", i));
        }
        big.bulkInsert(seed);
        database.executeQuery("ANALYZE TABLE " + BIG, null);
        database.executeQuery("CREATE INDEX ON " + BIG + " (ID)", null);
        List<Map<String, Object>> extra = new ArrayList<>(BIG_ROWS - 1_000);
        for (int i = 1_001; i <= BIG_ROWS; i++) {
            extra.add(Map.of("ID", (long) i, "VAL", i % QUERIES));
        }
        big.bulkInsert(extra);
        return database;
    }
}
