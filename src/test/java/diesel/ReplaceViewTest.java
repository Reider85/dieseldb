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

@Tag("query")
class ReplaceViewTest {
    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        execute("CREATE TABLE REPL_SRC (ID LONG PRIMARY KEY, NAME STRING)");
        execute("INSERT INTO REPL_SRC (ID, NAME) VALUES (1, 'a'), (2, 'b')");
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

    private static Object value(Map<String, Object> row, String column) {
        for (Map.Entry<String, Object> entry : row.entrySet()) {
            if (entry.getKey().equalsIgnoreCase(column)) {
                return entry.getValue();
            }
        }
        return null;
    }

    @Test
    void replaceChangesTheDefinition() {
        execute("CREATE VIEW REPL_VIEW AS SELECT ID FROM REPL_SRC");
        List<Map<String, Object>> before = select("SELECT * FROM REPL_VIEW WHERE ID = 1");
        assertEquals(1, before.get(0).size());
        execute("CREATE OR REPLACE VIEW REPL_VIEW AS SELECT ID, NAME FROM REPL_SRC");
        List<Map<String, Object>> after = select("SELECT * FROM REPL_VIEW WHERE ID = 1");
        assertEquals(2, after.get(0).size());
        assertEquals("a", value(after.get(0), "NAME"));
    }

    @Test
    void duplicateCreateWithoutReplaceIsRejected() {
        execute("CREATE VIEW REPL_DUP AS SELECT ID FROM REPL_SRC");
        assertThrows(IllegalArgumentException.class,
                () -> execute("CREATE VIEW REPL_DUP AS SELECT NAME FROM REPL_SRC"));
        assertEquals(2, select("SELECT * FROM REPL_SRC").size());
    }

    @Test
    void replacedDefinitionSurvivesRestart() {
        execute("CREATE VIEW REPL_RESTART AS SELECT ID FROM REPL_SRC");
        execute("CREATE OR REPLACE VIEW REPL_RESTART AS SELECT ID, NAME FROM REPL_SRC");
        database.close();
        database = new Database(tempDir.toString());
        List<Map<String, Object>> rows = select("SELECT * FROM REPL_RESTART WHERE ID = 2");
        assertEquals(1, rows.size());
        assertEquals("b", value(rows.get(0), "NAME"));
        List<Map<String, Object>> stored = select("SELECT * FROM DIESEL_VIEWS WHERE VIEW_NAME = 'REPL_RESTART'");
        assertEquals(1, stored.size());
        assertTrue(String.valueOf(value(stored.get(0), "VIEW_SQL")).contains("NAME"));
    }

    @Test
    void invalidViewDefinitionIsRejected() {
        assertThrows(IllegalArgumentException.class, () -> execute("CREATE VIEW REPL_BAD AS DELETE FROM REPL_SRC"));
        assertThrows(IllegalArgumentException.class, () -> execute("CREATE VIEW REPL_BAD SELECT ID FROM REPL_SRC"));
    }
}
