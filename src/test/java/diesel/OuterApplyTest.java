package diesel;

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
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("query")
public class OuterApplyTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE OA_O (ID LONG PRIMARY KEY, NAME STRING)", null);
        database.executeQuery("CREATE TABLE OA_I (ID LONG PRIMARY KEY, OWNER LONG, TAG STRING)", null);

        List<Map<String, Object>> outerRows = new ArrayList<>();
        for (int i = 1; i <= 3; i++) {
            Map<String, Object> row = new HashMap<>();
            row.put("ID", (long) i);
            row.put("NAME", "O" + i);
            outerRows.add(row);
        }
        database.getTable("OA_O").bulkInsert(outerRows);

        List<Map<String, Object>> innerRows = new ArrayList<>();
        long[] owners = {1, 1, 2};
        for (int i = 0; i < owners.length; i++) {
            Map<String, Object> row = new HashMap<>();
            row.put("ID", (long) (i + 1));
            row.put("OWNER", owners[i]);
            row.put("TAG", "T" + (i + 1));
            innerRows.add(row);
        }
        database.getTable("OA_I").bulkInsert(innerRows);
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
    void unmatchedOuterRowsArePreservedWithNulls() {
        List<Map<String, Object>> rows = select("SELECT O.ID AS OID, A.TAG AS TAG FROM OA_O O "
                + "OUTER APPLY (SELECT TAG FROM OA_I I WHERE I.OWNER = O.ID) A");
        assertEquals(4, rows.size());
        List<String> unmatched = new ArrayList<>();
        for (Map<String, Object> row : rows) {
            if (row.get("TAG") == null) {
                unmatched.add(String.valueOf(row.get("OID")));
            }
        }
        assertEquals(List.of("3"), unmatched);
    }

    @Test
    void nullRowCoversEverySubqueryColumn() {
        List<Map<String, Object>> rows = select("SELECT O.ID AS OID, A.TAG AS TAG, A.IID AS IID "
                + "FROM OA_O O OUTER APPLY (SELECT TAG, I.ID AS IID FROM OA_I I "
                + "WHERE I.OWNER = O.ID) A");
        assertEquals(4, rows.size());
        for (Map<String, Object> row : rows) {
            if (((Number) row.get("OID")).longValue() == 3L) {
                assertNull(row.get("TAG"));
                assertNull(row.get("IID"));
                return;
            }
        }
        throw new AssertionError("unmatched outer row not found: " + rows);
    }

    @Test
    void outerApplyIsCaseInsensitive() {
        List<Map<String, Object>> rows = select("SELECT O.ID AS OID, A.TAG AS TAG FROM OA_O O "
                + "outer apply (select TAG from OA_I I where I.OWNER = O.ID) A");
        assertEquals(4, rows.size());
    }

    @Test
    void aggregateSubqueryReturnsOneRowPerOuterRow() {
        List<Map<String, Object>> rows = select("SELECT O.ID AS OID, A.CNT AS CNT FROM OA_O O "
                + "OUTER APPLY (SELECT COUNT(*) AS CNT FROM OA_I I WHERE I.OWNER = O.ID) A");
        assertEquals(3, rows.size());
        Map<Long, Long> counts = new HashMap<>();
        for (Map<String, Object> row : rows) {
            counts.put(((Number) row.get("OID")).longValue(), ((Number) row.get("CNT")).longValue());
        }
        assertEquals(2L, counts.get(1L));
        assertEquals(1L, counts.get(2L));
        assertEquals(0L, counts.get(3L));
    }

    @Test
    void explainDescribesOuterApply() {
        Object result = database.executeQuery("EXPLAIN SELECT O.ID AS OID, A.TAG AS TAG FROM OA_O O "
                + "OUTER APPLY (SELECT TAG FROM OA_I I WHERE I.OWNER = O.ID) A", null);
        assertTrue(result instanceof String, "EXPLAIN must return a plan string");
        String plan = ((String) result).toLowerCase();
        assertTrue(plan.contains("apply"), "plan must mention APPLY: " + result);
        assertTrue(plan.contains("per outer row"), "plan must mention nested-loop execution: " + result);
    }
}
