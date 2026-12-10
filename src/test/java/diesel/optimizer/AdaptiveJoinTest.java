package diesel.optimizer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import diesel.ConfigLoader;
import diesel.Database;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.ResourceLock;

@Tag("query-full")
@ResourceLock(ConfigLoader.ADAPTIVE_JOIN_HASH_THRESHOLD)
class AdaptiveJoinTest {

    private static final String JOIN_SQL = "SELECT AJ_SMALL.ID FROM AJ_SMALL "
            + "INNER JOIN AJ_BIG ON AJ_SMALL.ID = AJ_BIG.SMALL_ID";

    @TempDir
    Path tempDir;

    private Database database;
    private String originalThreshold;

    @BeforeEach
    void setUp() {
        originalThreshold = System.getProperty(ConfigLoader.ADAPTIVE_JOIN_HASH_THRESHOLD);
        System.clearProperty(ConfigLoader.ADAPTIVE_JOIN_HASH_THRESHOLD);
        database = new Database(tempDir.toString());
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
        if (originalThreshold == null) {
            System.clearProperty(ConfigLoader.ADAPTIVE_JOIN_HASH_THRESHOLD);
        } else {
            System.setProperty(ConfigLoader.ADAPTIVE_JOIN_HASH_THRESHOLD, originalThreshold);
        }
    }

    @Test
    void smallBuildSideUsesHashJoin() {
        database.executeQuery("CREATE TABLE AJ_SMALL (ID INTEGER, VAL INTEGER)", null);
        database.executeQuery("CREATE TABLE AJ_BIG (ID INTEGER, SMALL_ID INTEGER)", null);
        List<Map<String, Object>> smallRows = new ArrayList<>(100);
        List<Map<String, Object>> bigRows = new ArrayList<>(100);
        for (int i = 1; i <= 100; i++) {
            Map<String, Object> small = new LinkedHashMap<>();
            small.put("ID", i);
            small.put("VAL", i);
            smallRows.add(small);
            Map<String, Object> big = new LinkedHashMap<>();
            big.put("ID", i);
            big.put("SMALL_ID", i);
            bigRows.add(big);
        }
        database.getTable("AJ_SMALL").bulkInsert(smallRows);
        database.getTable("AJ_BIG").bulkInsert(bigRows);

        String plan = (String) database.executeQuery("EXPLAIN ANALYZE " + JOIN_SQL, null);
        assertTrue(plan.contains("In-Memory Hash Join"), plan);
        assertTrue(plan.contains("adaptive join: build rows=100, threshold=10000, algorithm=HASH, switched=false"), plan);

        @SuppressWarnings("unchecked")
        List<Map<String, Object>> result = (List<Map<String, Object>>) database.executeQuery(JOIN_SQL, null);
        assertEquals(100, result.size());
    }

    @Test
    @Timeout(180)
    void largeBuildSideUsesNestedLoop() {
        database.executeQuery("CREATE TABLE AJ_SMALL (ID INTEGER, VAL INTEGER)", null);
        database.executeQuery("CREATE TABLE AJ_BIG (ID INTEGER, SMALL_ID INTEGER)", null);
        List<Map<String, Object>> smallRows = new ArrayList<>(10);
        for (int i = 1; i <= 10; i++) {
            Map<String, Object> small = new LinkedHashMap<>();
            small.put("ID", i);
            small.put("VAL", i);
            smallRows.add(small);
        }
        database.getTable("AJ_SMALL").bulkInsert(smallRows);

        for (int batch = 0; batch < 10; batch++) {
            List<Map<String, Object>> bigRows = new ArrayList<>(100_000);
            for (int i = batch * 100_000 + 1; i <= (batch + 1) * 100_000; i++) {
                Map<String, Object> big = new LinkedHashMap<>();
                big.put("ID", i);
                big.put("SMALL_ID", i <= 10 ? i : -1);
                bigRows.add(big);
            }
            database.getTable("AJ_BIG").bulkInsert(bigRows);
        }

        String explain = (String) database.executeQuery("EXPLAIN " + JOIN_SQL, null);
        assertTrue(explain.contains("adaptive threshold=10000"), explain);

        String plan = (String) database.executeQuery("EXPLAIN ANALYZE " + JOIN_SQL, null);
        assertTrue(plan.contains("adaptive join: build rows=1000000, threshold=10000, algorithm=NESTED_LOOP, switched=true"), plan);

        @SuppressWarnings("unchecked")
        List<Map<String, Object>> result = (List<Map<String, Object>>) database.executeQuery(JOIN_SQL, null);
        assertEquals(10, result.size());
    }
}
