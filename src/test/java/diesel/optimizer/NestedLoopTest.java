package diesel.optimizer;

import diesel.Database;
import diesel.Table;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("query-full")
class NestedLoopTest {
    @TempDir
    Path tempDir;
    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    private Table createTable(String name) {
        Map<String, Class<?>> types = new HashMap<>();
        types.put("ID", Long.class);
        types.put("REF_ID", Long.class);
        database.createTable(name, List.of("ID", "REF_ID"), types, null);
        return database.getTable(name);
    }

    @Test
    void twoSmallAnalyzedTablesUseNestedLoop() {
        Table left = createTable("NL_A");
        Table right = createTable("NL_B");
        List<Map<String, Object>> rows = new ArrayList<>();
        for (int i = 1; i <= 10; i++) {
            rows.add(Map.of("ID", (long) i, "REF_ID", (long) i));
        }
        left.bulkInsert(rows);
        right.bulkInsert(rows);
        database.executeQuery("ANALYZE TABLE NL_A", null);
        database.executeQuery("ANALYZE TABLE NL_B", null);

        String plan = (String) database.executeQuery("EXPLAIN SELECT NL_A.ID FROM NL_A "
                + "INNER JOIN NL_B ON NL_A.ID = NL_B.REF_ID", null);
        assertTrue(plan.contains("Nested Loop (chosen by statistics)"), plan);

        JoinCostModel model = JoinCostModel.fromConfig();
        assertEquals(JoinAlgorithm.NESTED_LOOP, model.chooseAlgorithm(10, 10, false));
        assertTrue(model.nestedLoopCost(10, 10) < model.hashJoinCost(10, 10));
        assertEquals(JoinAlgorithm.MERGE, model.chooseAlgorithm(10, 10, true));
        assertTrue(!JoinAlgorithm.MERGE.executable());

        @SuppressWarnings("unchecked")
        List<Map<String, Object>> result = (List<Map<String, Object>>) database.executeQuery(
                "SELECT NL_A.ID FROM NL_A INNER JOIN NL_B ON NL_A.ID = NL_B.REF_ID", null);
        assertEquals(10, result.size());
    }
}
