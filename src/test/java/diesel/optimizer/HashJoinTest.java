package diesel.optimizer;

import diesel.Database;
import diesel.Table;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("query-full")
class HashJoinTest {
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

    private Table createTable(String name, List<String> columns) {
        Map<String, Class<?>> types = new HashMap<>();
        types.put("ID", Long.class);
        if (columns.contains("NAME")) {
            types.put("NAME", String.class);
        }
        if (columns.contains("USER_ID")) {
            types.put("USER_ID", Long.class);
        }
        database.createTable(name, columns, types, null);
        return database.getTable(name);
    }

    @Test
    @Timeout(180)
    void oneThousandPlusOneMillionRowsUseHashJoinWithSmallBuildSide() {
        Table small = createTable("HJ_SMALL", List.of("ID", "NAME"));
        List<Map<String, Object>> smallRows = new ArrayList<>();
        for (int i = 1; i <= 1_000; i++) {
            smallRows.add(Map.of("ID", (long) i, "NAME", "N" + i));
        }
        small.bulkInsert(smallRows);
        small.createUniqueIndex("ID");

        Table big = createTable("HJ_BIG", List.of("ID", "USER_ID"));
        for (int batch = 0; batch < 10; batch++) {
            List<Map<String, Object>> rows = new ArrayList<>(100_000);
            for (int i = batch * 100_000; i < (batch + 1) * 100_000; i++) {
                rows.add(Map.of("ID", (long) i, "USER_ID", (long) (i % 1_000 + 1)));
            }
            big.bulkInsert(rows);
        }
        big.createUniqueIndex("ID");

        database.executeQuery("ANALYZE TABLE HJ_SMALL", null);
        database.executeQuery("ANALYZE TABLE HJ_BIG", null);

        String plan = (String) database.executeQuery("EXPLAIN SELECT HJ_SMALL.ID FROM HJ_SMALL "
                + "INNER JOIN HJ_BIG ON HJ_SMALL.ID = HJ_BIG.USER_ID WHERE HJ_BIG.ID = 1", null);
        assertTrue(plan.contains("Hash Join"), plan);
        assertTrue(plan.contains("pushed filters:"), plan);

        JoinCostModel model = JoinCostModel.fromConfig();
        assertEquals(JoinAlgorithm.HASH,
                model.chooseAlgorithm(1_000, 1_000_000, false));
        assertTrue(model.hashJoinCost(1_000, 1_000_000) < model.nestedLoopCost(1_000, 1_000_000));

        @SuppressWarnings("unchecked")
        List<Map<String, Object>> result = (List<Map<String, Object>>) database.executeQuery(
                "SELECT HJ_SMALL.ID FROM HJ_SMALL INNER JOIN HJ_BIG ON HJ_SMALL.ID = HJ_BIG.USER_ID "
                        + "WHERE HJ_BIG.ID = 1", null);
        assertEquals(1, result.size());
        assertEquals(2L, result.get(0).get("ID"));
    }
}
