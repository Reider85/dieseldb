package diesel;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("query")
public class NullFillTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE NF_L (L_ID LONG PRIMARY KEY, L_NAME STRING)", null);
        database.executeQuery("CREATE TABLE NF_R (R_ID LONG PRIMARY KEY, L_ID LONG, R_NAME STRING)", null);
        database.executeQuery("INSERT INTO NF_L (L_ID, L_NAME) VALUES (1, 'L1')", null);
        database.executeQuery("INSERT INTO NF_L (L_ID, L_NAME) VALUES (2, 'L2')", null);
        database.executeQuery("INSERT INTO NF_L (L_ID, L_NAME) VALUES (3, 'L3')", null);
        database.executeQuery("INSERT INTO NF_R (R_ID, L_ID, R_NAME) VALUES (1, 2, 'R1')", null);
        database.executeQuery("INSERT INTO NF_R (R_ID, L_ID, R_NAME) VALUES (2, 3, 'R2')", null);
        database.executeQuery("INSERT INTO NF_R (R_ID, L_ID, R_NAME) VALUES (3, 4, 'R3')", null);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> select(String joinKeywords) {
        return (List<Map<String, Object>>) database.executeQuery(
                "SELECT NF_L.L_ID, NF_R.R_ID, NF_L.L_NAME, NF_R.R_NAME "
                        + "FROM NF_L " + joinKeywords + " JOIN NF_R ON NF_L.L_ID = NF_R.L_ID", null);
    }

    private Map<String, Object> rowWith(List<Map<String, Object>> rows, String key, long value) {
        return rows.stream()
                .filter(row -> row.get(key) instanceof Number number && number.longValue() == value)
                .findFirst()
                .orElse(null);
    }

    @Test
    void fullOuterJoinFillsNullsOnBothSides() {
        List<Map<String, Object>> rows = select("FULL OUTER");
        assertEquals(4, rows.size());

        Map<String, Object> leftOnly = rowWith(rows, "L_ID", 1);
        assertTrue(leftOnly != null, "unmatched left row must be present");
        assertNull(leftOnly.get("R_ID"));
        assertNull(leftOnly.get("R_NAME"));
        assertEquals("L1", leftOnly.get("L_NAME"));

        Map<String, Object> rightOnly = rowWith(rows, "R_ID", 3);
        assertTrue(rightOnly != null, "unmatched right row must be present");
        assertNull(rightOnly.get("L_ID"));
        assertNull(rightOnly.get("L_NAME"));
        assertEquals("R3", rightOnly.get("R_NAME"));

        Map<String, Object> matched = rowWith(rows, "L_ID", 2);
        assertTrue(matched != null, "matched row must be present");
        assertEquals(1, ((Number) matched.get("R_ID")).intValue());
        assertEquals("L2", matched.get("L_NAME"));
        assertEquals("R1", matched.get("R_NAME"));
    }

    @Test
    void leftOuterJoinFillsNullsOnRightSide() {
        List<Map<String, Object>> rows = select("LEFT OUTER");
        assertEquals(3, rows.size());
        Map<String, Object> unmatched = rowWith(rows, "L_ID", 1);
        assertTrue(unmatched != null, "all left rows must be preserved");
        assertNull(unmatched.get("R_ID"));
        assertNull(unmatched.get("R_NAME"));
    }

    @Test
    void rightOuterJoinFillsNullsOnLeftSide() {
        List<Map<String, Object>> rows = select("RIGHT OUTER");
        assertEquals(3, rows.size());
        Map<String, Object> unmatched = rowWith(rows, "R_ID", 3);
        assertTrue(unmatched != null, "all right rows must be preserved");
        assertNull(unmatched.get("L_ID"));
        assertNull(unmatched.get("L_NAME"));
    }

    @Test
    void nullJoinKeysRemainUnmatched() {
        database.executeQuery("CREATE TABLE NK_L (LK LONG, LV STRING)", null);
        database.executeQuery("CREATE TABLE NK_R (RK LONG, RV STRING)", null);
        Map<String, Object> leftNull = new HashMap<>();
        leftNull.put("LK", null);
        leftNull.put("LV", "left-null");
        Map<String, Object> rightNull = new HashMap<>();
        rightNull.put("RK", null);
        rightNull.put("RV", "right-null");
        database.getTable("NK_L").bulkInsert(List.of(leftNull));
        database.getTable("NK_R").bulkInsert(List.of(rightNull));

        List<Map<String, Object>> rows = (List<Map<String, Object>>) database.executeQuery(
                "SELECT NK_L.LK, NK_R.RK FROM NK_L FULL OUTER JOIN NK_R ON NK_L.LK = NK_R.RK", null);
        assertEquals(2, rows.size(), "NULL join keys never match");
        assertTrue(rows.stream().anyMatch(row -> row.get("LK") == null && row.get("RK") == null));
    }
}
