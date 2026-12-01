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
public class MultipleLateralTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE ML_A (ID LONG PRIMARY KEY, K LONG)", null);
        database.executeQuery("CREATE TABLE ML_B (ID LONG PRIMARY KEY, K LONG, V STRING)", null);
        database.executeQuery("CREATE TABLE ML_C (V STRING PRIMARY KEY, N LONG)", null);

        List<Map<String, Object>> aRows = new ArrayList<>();
        long[] keys = {10, 20};
        for (int i = 0; i < keys.length; i++) {
            Map<String, Object> row = new HashMap<>();
            row.put("ID", (long) (i + 1));
            row.put("K", keys[i]);
            aRows.add(row);
        }
        database.getTable("ML_A").bulkInsert(aRows);

        List<Map<String, Object>> bRows = new ArrayList<>();
        String[] values = {"x", "y", "z"};
        long[] bKeys = {10, 20, 20};
        for (int i = 0; i < bKeys.length; i++) {
            Map<String, Object> row = new HashMap<>();
            row.put("ID", (long) (i + 1));
            row.put("K", bKeys[i]);
            row.put("V", values[i]);
            bRows.add(row);
        }
        database.getTable("ML_B").bulkInsert(bRows);

        List<Map<String, Object>> cRows = new ArrayList<>();
        long[] numbers = {100, 200, 300};
        for (int i = 0; i < values.length; i++) {
            Map<String, Object> row = new HashMap<>();
            row.put("V", values[i]);
            row.put("N", numbers[i]);
            cRows.add(row);
        }
        database.getTable("ML_C").bulkInsert(cRows);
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
    void twoLateralJoinsResolveInOrder() {
        List<Map<String, Object>> rows = select("SELECT A.ID AS AID, B.V AS BV, C.N AS CN FROM ML_A A "
                + "CROSS JOIN LATERAL (SELECT V FROM ML_B B WHERE B.K = A.K) B "
                + "CROSS JOIN LATERAL (SELECT N FROM ML_C C WHERE C.V = B.V) C");
        assertEquals(3, rows.size());
        List<String> actual = new ArrayList<>();
        for (Map<String, Object> row : rows) {
            actual.add(row.get("AID") + ":" + row.get("BV") + ":" + row.get("CN"));
        }
        actual.sort(Comparator.naturalOrder());
        assertEquals(List.of("1:x:100", "2:y:200", "2:z:300"), actual);
    }

    @Test
    void secondLateralCanFilterByFirstAliasColumn() {
        List<Map<String, Object>> rows = select("SELECT A.ID AS AID, B.V AS BV, C.N AS CN FROM ML_A A "
                + "CROSS JOIN LATERAL (SELECT V FROM ML_B B WHERE B.K = A.K) B "
                + "CROSS JOIN LATERAL (SELECT N FROM ML_C C WHERE C.V = B.V AND C.N > 150) C");
        assertEquals(2, rows.size());
    }
}
