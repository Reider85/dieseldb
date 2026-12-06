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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Prompt 4 #109: BIT VARYING(n) stores bit strings up to the declared width. */
@Tag("query")
class BitVaryingTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE T_VARBIT (ID LONG PRIMARY KEY, FLAGS BIT VARYING(8))", null);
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
    void variableLengthValuesKeepTheirOriginalLength() {
        database.executeQuery("INSERT INTO T_VARBIT (ID, FLAGS) VALUES (1, '101'), (2, '10101010')", null);
        List<Map<String, Object>> rows = select("SELECT ID, FLAGS FROM T_VARBIT ORDER BY ID");
        assertEquals(2, rows.size());
        assertEquals("101", rows.get(0).get("FLAGS"));
        assertEquals("10101010", rows.get(1).get("FLAGS"));
    }

    @Test
    void valueLongerThanDeclaredWidthIsRejected() {
        assertThrows(RuntimeException.class, () ->
                database.executeQuery("INSERT INTO T_VARBIT (ID, FLAGS) VALUES (3, '101010101')", null));
        assertEquals(0, select("SELECT ID FROM T_VARBIT WHERE ID = 3").size());
    }

    @Test
    void ddlRendersDeclaredWidth() {
        assertTrue(select("SHOW CREATE TABLE T_VARBIT").get(0).get("create_table").toString()
                .contains("FLAGS BIT VARYING(8)"));
    }

    @Test
    void bitVaryingValueCanBeMasked() {
        database.executeQuery("INSERT INTO T_VARBIT (ID, FLAGS) VALUES (1, '1010')", null);
        assertEquals("1000", select("SELECT FLAGS & B'1100' AS masked FROM T_VARBIT WHERE ID = 1")
                .get(0).get("masked"));
    }
}
