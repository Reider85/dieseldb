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
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.ResourceLock;

@Tag("query-full")
@ResourceLock(ConfigLoader.ADAPTIVE_JOIN_HASH_THRESHOLD)
class SwitchTest {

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
        database.executeQuery("CREATE TABLE AJ_SMALL (ID INTEGER, VAL INTEGER)", null);
        database.executeQuery("CREATE TABLE AJ_BIG (ID INTEGER, SMALL_ID INTEGER)", null);
        List<Map<String, Object>> smallRows = new ArrayList<>(200);
        List<Map<String, Object>> bigRows = new ArrayList<>(200);
        for (int i = 1; i <= 200; i++) {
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
    void defaultThresholdKeepsHashJoin() {
        String plan = (String) database.executeQuery("EXPLAIN ANALYZE " + JOIN_SQL, null);

        assertTrue(plan.contains("adaptive join: build rows=200, threshold=10000, algorithm=HASH, switched=false"), plan);
        assertTrue(plan.contains("hash join table size: 200"), plan);
    }

    @Test
    void loweredThresholdSwitchesToNestedLoopAtRuntime() {
        System.setProperty(ConfigLoader.ADAPTIVE_JOIN_HASH_THRESHOLD, "50");

        String plan = (String) database.executeQuery("EXPLAIN ANALYZE " + JOIN_SQL, null);

        assertTrue(plan.contains("adaptive join: build rows=200, threshold=50, algorithm=NESTED_LOOP, switched=true"), plan);

        @SuppressWarnings("unchecked")
        List<Map<String, Object>> result = (List<Map<String, Object>>) database.executeQuery(JOIN_SQL, null);
        assertEquals(200, result.size());
    }

    @Test
    void cardinalityEqualToThresholdSwitches() {
        System.setProperty(ConfigLoader.ADAPTIVE_JOIN_HASH_THRESHOLD, "200");

        String plan = (String) database.executeQuery("EXPLAIN ANALYZE " + JOIN_SQL, null);

        assertTrue(plan.contains("adaptive join: build rows=200, threshold=200, algorithm=NESTED_LOOP, switched=true"), plan);
    }
}
