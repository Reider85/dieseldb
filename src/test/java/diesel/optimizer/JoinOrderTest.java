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
class JoinOrderTest {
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

    private Table createTable(String name, int rows) {
        Map<String, Class<?>> types = new HashMap<>();
        types.put("ID", Long.class);
        types.put("MAIN_ID", Long.class);
        database.createTable(name, List.of("ID", "MAIN_ID"), types, null);
        Table table = database.getTable(name);
        List<Map<String, Object>> values = new ArrayList<>(rows);
        for (int i = 0; i < rows; i++) {
            values.add(Map.of("ID", (long) i, "MAIN_ID", (long) (i % 8 + 1)));
        }
        table.bulkInsert(values);
        database.executeQuery("ANALYZE TABLE " + name, null);
        return table;
    }

    @Test
    void fourTableJoinUsesCostBasedOrderInExplain() {
        createTable("JO_MAIN", 8);
        createTable("JO_C", 20_000);
        createTable("JO_B", 500);
        createTable("JO_A", 5);

        String plan = (String) database.executeQuery("EXPLAIN SELECT JO_MAIN.ID FROM JO_MAIN "
                + "INNER JOIN JO_C ON JO_MAIN.ID = JO_C.MAIN_ID "
                + "INNER JOIN JO_B ON JO_C.ID = JO_B.MAIN_ID "
                + "INNER JOIN JO_A ON JO_B.ID = JO_A.MAIN_ID", null);

        int a = plan.indexOf("<-> JO_A");
        int b = plan.indexOf("<-> JO_B");
        int c = plan.indexOf("<-> JO_C");
        assertTrue(a >= 0 && b >= 0 && c >= 0, plan);
        assertTrue(c < b && b < a, plan);

        JoinOrderEnumerator enumerator = JoinOrderEnumerator.fromConfig();
        Map<String, Long> rowCounts = Map.of("JO_MAIN", 8L, "JO_A", 5L, "JO_B", 500L, "JO_C", 20_000L);
        Map<String, Long> distinct = Map.of("JO_MAIN", 8L, "JO_A", 5L, "JO_B", 500L, "JO_C", 20_000L);
        List<JoinOrderEnumerator.JoinEdge> edges = List.of(
                new JoinOrderEnumerator.JoinEdge("JO_MAIN", "JO_A"),
                new JoinOrderEnumerator.JoinEdge("JO_MAIN", "JO_B"),
                new JoinOrderEnumerator.JoinEdge("JO_MAIN", "JO_C"));
        assertEquals(List.of("JO_A", "JO_B", "JO_C"),
                enumerator.enumerate("JO_MAIN", List.of("JO_C", "JO_B", "JO_A"), rowCounts, distinct, edges));
    }
}
