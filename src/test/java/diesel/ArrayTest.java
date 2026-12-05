package diesel;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("query")
class ArrayTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE ARR_T (ID LONG PRIMARY KEY, VALS INTEGER[])", null);
        database.executeQuery("INSERT INTO ARR_T (ID, VALS) VALUES "
                + "(1, '{1,2,3}'::INTEGER[]), (2, '{7,8}'::INTEGER[])", null);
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
        return (List<Map<String, Object>>) database.executeQuery(sql, null);
    }

    @Test
    void typedArrayLiteralIsStoredAsList() {
        List<Map<String, Object>> rows = select("SELECT VALS FROM ARR_T WHERE ID = 1");
        assertEquals(1, rows.size());
        Object value = rows.get(0).get("VALS");
        assertInstanceOf(List.class, value);
        assertEquals(List.of(1, 2, 3), value);
    }

    @Test
    void overlapOperatorMatchesSharedElements() {
        List<Map<String, Object>> rows = select("SELECT ID FROM ARR_T WHERE VALS && '{3,4,5}' ORDER BY ID");
        assertEquals(List.of(1L), ids(rows));
        rows = select("SELECT ID FROM ARR_T WHERE VALS && '{9,10}'");
        assertEquals(0, rows.size());
    }

    @Test
    void containedByOperatorMatchesSuperset() {
        List<Map<String, Object>> rows = select("SELECT ID FROM ARR_T WHERE VALS <@ '{1,2,3,4}' ORDER BY ID");
        assertEquals(List.of(1L), ids(rows));
    }

    @Test
    void concatenationOperatorAppendsElements() {
        List<Map<String, Object>> rows = select("SELECT VALS || '{4,5}' AS joined FROM ARR_T WHERE ID = 1");
        assertEquals(1, rows.size());
        assertEquals(List.of(1, 2, 3, 4, 5), rows.get(0).get("joined"));
        assertFalse(rows.get(0).keySet().stream().anyMatch(key -> key.startsWith("__JSONB_")));
        assertTrue(rows.get(0).containsKey("joined"));
    }

    @Test
    void multidimensionalTextArrayIsStoredAsNestedLists() {
        database.executeQuery("CREATE TABLE ARR_2 (ID LONG PRIMARY KEY, VALS TEXT[][])", null);
        database.executeQuery("INSERT INTO ARR_2 (ID, VALS) VALUES (1, '{{a,b},{c,d}}'::TEXT[][])", null);
        List<Map<String, Object>> rows = select("SELECT VALS FROM ARR_2 WHERE ID = 1");
        assertEquals(1, rows.size());
        assertInstanceOf(List.class, rows.get(0).get("VALS"));
        List<?> nested = (List<?>) rows.get(0).get("VALS");
        assertEquals(List.of("a", "b"), nested.get(0));
        assertEquals(List.of("c", "d"), nested.get(1));
        assertEquals(1, select("SELECT ID FROM ARR_2 WHERE VALS && '{{\"a\",\"b\"}}'").size());
    }

    private static List<Long> ids(List<Map<String, Object>> rows) {
        return rows.stream().map(row -> ((Number) row.get("ID")).longValue()).toList();
    }
}
