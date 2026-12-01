package diesel;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("query")
public class LateralJoinTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE LJ_O (ID LONG PRIMARY KEY, NAME STRING)", null);
        database.executeQuery("CREATE TABLE LJ_I (ID LONG PRIMARY KEY, OWNER LONG, TAG STRING)", null);

        List<Map<String, Object>> outerRows = new ArrayList<>();
        for (int i = 1; i <= 3; i++) {
            Map<String, Object> row = new HashMap<>();
            row.put("ID", (long) i);
            row.put("NAME", "O" + i);
            outerRows.add(row);
        }
        database.getTable("LJ_O").bulkInsert(outerRows);

        List<Map<String, Object>> innerRows = new ArrayList<>();
        long[] owners = {1, 1, 1, 2};
        for (int i = 0; i < owners.length; i++) {
            Map<String, Object> row = new HashMap<>();
            row.put("ID", (long) (i + 1));
            row.put("OWNER", owners[i]);
            row.put("TAG", "T" + (i + 1));
            innerRows.add(row);
        }
        database.getTable("LJ_I").bulkInsert(innerRows);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> select(String sql) {
        Object result = database.executeQuery(sql, null);
        assertTrue(result instanceof List<?>, "expected a row set");
        return (List<Map<String, Object>>) result;
    }

    @Test
    void correlatedSubqueryReturnsMultipleRowsPerOuterRow() {
        List<Map<String, Object>> rows = select("SELECT O.ID AS OID, I.TAG AS TAG FROM LJ_O O "
                + "CROSS JOIN LATERAL (SELECT TAG FROM LJ_I I WHERE I.OWNER = O.ID) I");
        assertEquals(4, rows.size());
        List<String> tags = new ArrayList<>();
        for (Map<String, Object> row : rows) {
            tags.add(String.valueOf(row.get("TAG")));
        }
        tags.sort(Comparator.naturalOrder());
        assertEquals(List.of("T1", "T2", "T3", "T4"), tags);
    }

    @Test
    void lateralJoinIsCaseInsensitive() {
        List<Map<String, Object>> rows = select("SELECT O.ID AS OID, I.TAG AS TAG FROM LJ_O O "
                + "cross join lateral (SELECT TAG FROM LJ_I I WHERE I.OWNER = O.ID) I");
        assertEquals(4, rows.size());
    }

    @Test
    void aggregateLateralSubqueryReturnsOneRowPerOuterRow() {
        List<Map<String, Object>> rows = select("SELECT O.ID AS OID, L.CNT AS CNT FROM LJ_O O "
                + "CROSS JOIN LATERAL (SELECT COUNT(*) AS CNT FROM LJ_I I WHERE I.OWNER = O.ID) L");
        assertEquals(3, rows.size());
        Map<Long, Long> counts = new HashMap<>();
        for (Map<String, Object> row : rows) {
            counts.put(((Number) row.get("OID")).longValue(), ((Number) row.get("CNT")).longValue());
        }
        assertEquals(3L, counts.get(1L));
        assertEquals(1L, counts.get(2L));
        assertEquals(0L, counts.get(3L));
    }

    @Test
    void explainDescribesLateralJoin() {
        Object result = database.executeQuery("EXPLAIN SELECT O.ID AS OID, I.TAG AS TAG FROM LJ_O O "
                + "CROSS JOIN LATERAL (SELECT TAG FROM LJ_I I WHERE I.OWNER = O.ID) I", null);
        assertTrue(result instanceof String, "EXPLAIN must return a plan string");
        assertTrue(((String) result).contains("lateral"), "plan must mention LATERAL: " + result);
    }
}
