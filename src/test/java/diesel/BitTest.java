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
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Prompt 4 #109: BIT literals, bitwise operators and BIT column storage. */
@Tag("query")
class BitTest {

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

    private void execute(String sql) {
        database.executeQuery(sql, null);
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> select(String sql) {
        return (List<Map<String, Object>>) database.executeQuery(sql, null);
    }

    private Object scalar(String expression) {
        return select(expression).get(0).values().iterator().next();
    }

    @Test
    void bitwiseAndReturnsCanonicalBitString() {
        assertEquals("1000", scalar("SELECT B'1010' & B'1100'"));
        assertEquals("1000", scalar("SELECT B'1010' & B'1100' AS result"));
    }

    @Test
    void otherBitwiseOperatorsAreSupported() {
        assertEquals("1110", scalar("SELECT B'1010' | B'1100'"));
        assertEquals("0110", scalar("SELECT B'1010' # B'1100'"));
        assertEquals("0101", scalar("SELECT ~ B'1010'"));
    }

    @Test
    void bitColumnStoresCanonicalValue() {
        execute("CREATE TABLE T_BIT (ID LONG PRIMARY KEY, FLAGS BIT(8))");
        execute("INSERT INTO T_BIT (ID, FLAGS) VALUES (1, '1010'), (2, '1100')");
        assertEquals("1010", select("SELECT FLAGS FROM T_BIT WHERE ID = 1").get(0).get("FLAGS"));
        assertTrue(select("SHOW CREATE TABLE T_BIT").get(0).get("create_table").toString().contains("FLAGS BIT(8)"));
    }

    @Test
    void bitOperatorsWorkInProjectionAndWhere() {
        execute("CREATE TABLE T_BIT_FILTER (ID LONG PRIMARY KEY, FLAGS BIT(8))");
        execute("INSERT INTO T_BIT_FILTER (ID, FLAGS) VALUES (1, '1010'), (2, '0010')");
        Map<String, Object> projected = select("SELECT FLAGS & B'1100' AS masked FROM T_BIT_FILTER WHERE ID = 1").get(0);
        assertEquals("1000", projected.get("masked"));
        assertFalse(projected.keySet().stream().anyMatch(key -> key.startsWith("__JSONB_")));
        List<Map<String, Object>> rows = select(
                "SELECT ID FROM T_BIT_FILTER WHERE FLAGS & B'1000' = B'1000' ORDER BY ID");
        assertEquals(1, rows.size());
        assertEquals(1L, rows.get(0).get("ID"));
    }

    @Test
    void bitColumnSurvivesRestart() {
        execute("CREATE TABLE T_BIT_RESTART (ID LONG PRIMARY KEY, FLAGS BIT)");
        execute("INSERT INTO T_BIT_RESTART (ID, FLAGS) VALUES (1, '1010')");
        database.close();
        database = new Database(tempDir.toString());
        assertEquals("1010", select("SELECT FLAGS FROM T_BIT_RESTART WHERE ID = 1").get(0).get("FLAGS"));
    }
}
