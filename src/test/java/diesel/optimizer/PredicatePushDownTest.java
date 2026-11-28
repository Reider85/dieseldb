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
class PredicatePushDownTest {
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

    @Test
    void whereOnInnerTableIsPushedIntoOuterJoinInputScan() {
        Map<String, Class<?>> leftTypes = new HashMap<>();
        leftTypes.put("ID", Long.class);
        leftTypes.put("NAME", String.class);
        database.createTable("PP_L", List.of("ID", "NAME"), leftTypes, null);

        Map<String, Class<?>> rightTypes = new HashMap<>();
        rightTypes.put("ID", Long.class);
        rightTypes.put("L_ID", Long.class);
        rightTypes.put("STATUS", String.class);
        database.createTable("PP_R", List.of("ID", "L_ID", "STATUS"), rightTypes, null);

        Table left = database.getTable("PP_L");
        Table right = database.getTable("PP_R");
        List<Map<String, Object>> leftRows = new ArrayList<>();
        List<Map<String, Object>> rightRows = new ArrayList<>();
        for (int i = 1; i <= 5; i++) {
            leftRows.add(Map.of("ID", (long) i, "NAME", "N" + i));
            Map<String, Object> row = new HashMap<>();
            row.put("ID", (long) i);
            row.put("L_ID", (long) i);
            row.put("STATUS", i <= 2 ? "A" : "B");
            rightRows.add(row);
        }
        left.bulkInsert(leftRows);
        right.bulkInsert(rightRows);
        database.executeQuery("CREATE INDEX ON PP_R (STATUS)", null);
        database.executeQuery("ANALYZE TABLE PP_L", null);
        database.executeQuery("ANALYZE TABLE PP_R", null);

        String plan = (String) database.executeQuery("EXPLAIN SELECT PP_L.ID FROM PP_L "
                + "LEFT OUTER JOIN PP_R ON PP_L.ID = PP_R.L_ID WHERE PP_R.STATUS = 'A'", null);
        assertTrue(plan.contains("pushed filters: PP_R.STATUS EQUALS 'A'"), plan);

        Map<String, List<ColumnFilter>> pushed = PredicatePushDown.pushDown(
                List.of(ColumnFilter.equality("PP_R.STATUS", "A")), List.of("PP_L", "PP_R"));
        assertEquals(1, pushed.size());
        assertEquals("STATUS", PredicatePushDown.bareColumn(pushed.get("PP_R").get(0)));
        assertEquals("PP_R", PredicatePushDown.tableOf(pushed.get("PP_R").get(0)));

        @SuppressWarnings("unchecked")
        List<Map<String, Object>> result = (List<Map<String, Object>>) database.executeQuery(
                "SELECT PP_L.ID FROM PP_L LEFT OUTER JOIN PP_R ON PP_L.ID = PP_R.L_ID "
                        + "WHERE PP_R.STATUS = 'A'", null);
        assertEquals(2, result.size());
    }
}
