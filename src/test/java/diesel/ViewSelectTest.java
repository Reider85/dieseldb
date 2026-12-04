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

@Tag("query")
class ViewSelectTest {
    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        execute("CREATE TABLE VIEW_SRC (ID LONG PRIMARY KEY, NAME STRING)");
        execute("INSERT INTO VIEW_SRC (ID, NAME) VALUES (1, 'a'), (2, 'b'), (3, 'c')");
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
    void selectFromViewMatchesDefiningSelect() {
        execute("CREATE VIEW VIEW_ACTIVE AS SELECT ID, NAME FROM VIEW_SRC WHERE ID > 1");
        List<Map<String, Object>> rows = select("SELECT * FROM VIEW_ACTIVE ORDER BY ID");
        assertEquals(2, rows.size());
        assertEquals(2L, ((Number) value(rows.get(0), "ID")).longValue());
        assertEquals("b", value(rows.get(0), "NAME"));
        assertEquals(3L, ((Number) value(rows.get(1), "ID")).longValue());
    }

    @Test
    void viewReflectsRowsInsertedAfterCreation() {
        execute("CREATE VIEW VIEW_FRESH AS SELECT ID FROM VIEW_SRC");
        assertEquals(3, select("SELECT * FROM VIEW_FRESH").size());
        execute("INSERT INTO VIEW_SRC (ID, NAME) VALUES (4, 'd')");
        assertEquals(4, select("SELECT * FROM VIEW_FRESH").size());
    }

    @Test
    void projectionAndTailArePreserved() {
        execute("CREATE VIEW VIEW_PROJ AS SELECT ID, NAME FROM VIEW_SRC");
        List<Map<String, Object>> rows = select("SELECT NAME FROM VIEW_PROJ WHERE ID = 2");
        assertEquals(1, rows.size());
        assertEquals("b", value(rows.get(0), "NAME"));
    }

    @Test
    void viewOverAnotherViewIsExpanded() {
        execute("CREATE VIEW VIEW_BASE AS SELECT ID FROM VIEW_SRC WHERE ID > 1");
        execute("CREATE VIEW VIEW_NESTED AS SELECT ID FROM VIEW_BASE WHERE ID < 3");
        List<Map<String, Object>> rows = select("SELECT * FROM VIEW_NESTED");
        assertEquals(1, rows.size());
        assertEquals(2L, ((Number) value(rows.get(0), "ID")).longValue());
    }

    @Test
    void viewAndDefinitionSurviveRestart() {
        execute("CREATE VIEW VIEW_PERSIST AS SELECT ID FROM VIEW_SRC");
        database.close();
        database = new Database(tempDir.toString());
        assertEquals(3, select("SELECT * FROM VIEW_PERSIST").size());
        assertEquals(1, select("SELECT * FROM DIESEL_VIEWS WHERE VIEW_NAME = 'VIEW_PERSIST'").size());
    }

    @Test
    void cyclicViewDefinitionIsRejected() {
        execute("CREATE VIEW VIEW_C1 AS SELECT ID FROM VIEW_SRC");
        execute("CREATE VIEW VIEW_C2 AS SELECT ID FROM VIEW_C1");
        assertThrows(IllegalArgumentException.class,
                () -> execute("CREATE OR REPLACE VIEW VIEW_C1 AS SELECT ID FROM VIEW_C2"));
    }
}
