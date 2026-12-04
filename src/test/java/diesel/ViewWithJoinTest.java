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

@Tag("query")
class ViewWithJoinTest {
    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        execute("CREATE TABLE VJ_A (ID LONG PRIMARY KEY, VAL STRING)");
        execute("CREATE TABLE VJ_B (A_ID LONG, LABEL STRING)");
        execute("INSERT INTO VJ_A (ID, VAL) VALUES (1, 'x'), (2, 'y')");
        execute("INSERT INTO VJ_B (A_ID, LABEL) VALUES (1, 'one'), (2, 'two')");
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
    void viewWithJoinExpandsToJoinedRows() {
        execute("CREATE VIEW VJ_JOINED AS SELECT a.ID, b.LABEL FROM VJ_A a "
                + "JOIN VJ_B b ON a.ID = b.A_ID");
        List<Map<String, Object>> rows = select("SELECT * FROM VJ_JOINED ORDER BY ID");
        assertEquals(2, rows.size());
        assertEquals("one", value(rows.get(0), "LABEL"));
        assertEquals("two", value(rows.get(1), "LABEL"));
    }

    @Test
    void viewWithJoinSupportsOuterFilter() {
        execute("CREATE VIEW VJ_FILTERED AS SELECT a.ID, b.LABEL FROM VJ_A a "
                + "JOIN VJ_B b ON a.ID = b.A_ID");
        List<Map<String, Object>> rows = select("SELECT LABEL FROM VJ_FILTERED WHERE ID = 2");
        assertEquals(1, rows.size());
        assertEquals("two", value(rows.get(0), "LABEL"));
    }

    @Test
    void joinViewSurvivesRestart() {
        execute("CREATE VIEW VJ_RESTART AS SELECT a.ID, b.LABEL FROM VJ_A a "
                + "JOIN VJ_B b ON a.ID = b.A_ID");
        database.close();
        database = new Database(tempDir.toString());
        assertEquals(2, select("SELECT * FROM VJ_RESTART").size());
    }
}
