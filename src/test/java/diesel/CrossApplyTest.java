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
public class CrossApplyTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE CA_O (ID LONG PRIMARY KEY, NAME STRING)", null);
        database.executeQuery("CREATE TABLE CA_I (ID LONG PRIMARY KEY, OWNER LONG, TAG STRING)", null);

        List<Map<String, Object>> outerRows = new ArrayList<>();
        for (int i = 1; i <= 3; i++) {
            Map<String, Object> row = new HashMap<>();
            row.put("ID", (long) i);
            row.put("NAME", "O" + i);
            outerRows.add(row);
        }
        database.getTable("CA_O").bulkInsert(outerRows);

        List<Map<String, Object>> innerRows = new ArrayList<>();
        long[] owners = {1, 1, 2};
        for (int i = 0; i < owners.length; i++) {
            Map<String, Object> row = new HashMap<>();
            row.put("ID", (long) (i + 1));
            row.put("OWNER", owners[i]);
            row.put("TAG", "T" + (i + 1));
            innerRows.add(row);
        }
        database.getTable("CA_I").bulkInsert(innerRows);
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
    void unmatchedOuterRowsAreDropped() {
        List<Map<String, Object>> rows = select("SELECT O.ID AS OID, I.TAG AS TAG FROM CA_O O "
                + "CROSS APPLY (SELECT TAG FROM CA_I I WHERE I.OWNER = O.ID) I");
        assertEquals(3, rows.size());
        List<String> tags = new ArrayList<>();
        for (Map<String, Object> row : rows) {
            tags.add(String.valueOf(row.get("TAG")));
        }
        tags.sort(Comparator.naturalOrder());
        assertEquals(List.of("T1", "T2", "T3"), tags);
        assertTrue(rows.stream().noneMatch(row -> ((Number) row.get("OID")).longValue() == 3L),
                "outer row without inner matches must be absent");
    }

    @Test
    void crossApplyIsCaseInsensitive() {
        List<Map<String, Object>> rows = select("SELECT O.ID AS OID, I.TAG AS TAG FROM CA_O O "
                + "cross apply (select TAG from CA_I I where I.OWNER = O.ID) I");
        assertEquals(3, rows.size());
    }

    @Test
    void crossApplyMatchesCrossJoinLateral() {
        List<Map<String, Object>> applyRows = select("SELECT O.ID AS OID, I.TAG AS TAG FROM CA_O O "
                + "CROSS APPLY (SELECT TAG FROM CA_I I WHERE I.OWNER = O.ID) I");
        List<Map<String, Object>> lateralRows = select("SELECT O.ID AS OID, I.TAG AS TAG FROM CA_O O "
                + "CROSS JOIN LATERAL (SELECT TAG FROM CA_I I WHERE I.OWNER = O.ID) I");
        assertEquals(keys(applyRows), keys(lateralRows));
    }

    @Test
    void explainDescribesCrossApply() {
        Object result = database.executeQuery("EXPLAIN SELECT O.ID AS OID, I.TAG AS TAG FROM CA_O O "
                + "CROSS APPLY (SELECT TAG FROM CA_I I WHERE I.OWNER = O.ID) I", null);
        assertTrue(result instanceof String, "EXPLAIN must return a plan string");
        String plan = ((String) result).toLowerCase();
        assertTrue(plan.contains("apply"), "plan must mention APPLY: " + result);
        assertTrue(plan.contains("per outer row"), "plan must mention nested-loop execution: " + result);
    }

    private List<String> keys(List<Map<String, Object>> rows) {
        List<String> keys = new ArrayList<>();
        for (Map<String, Object> row : rows) {
            keys.add(row.get("OID") + ":" + row.get("TAG"));
        }
        keys.sort(Comparator.naturalOrder());
        return keys;
    }
}
