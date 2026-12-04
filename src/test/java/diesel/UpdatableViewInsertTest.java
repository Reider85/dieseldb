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
class UpdatableViewInsertTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        execute("CREATE TABLE UV_INSERT_SRC (ID LONG PRIMARY KEY, NAME STRING)");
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
    void insertThroughViewCreatesRowInUnderlyingTable() {
        execute("CREATE VIEW UV_INSERT_V AS SELECT ID, NAME FROM UV_INSERT_SRC");
        execute("INSERT INTO UV_INSERT_V (ID, NAME) VALUES (1, 'alpha')");
        List<Map<String, Object>> rows = select("SELECT * FROM UV_INSERT_SRC WHERE ID = 1");
        assertEquals(1, rows.size());
        assertEquals("alpha", value(rows.get(0), "NAME"));
    }

    @Test
    void insertThroughViewIsImmediatelyVisibleWhenReadingTheView() {
        execute("CREATE VIEW UV_INSERT_VISIBLE AS SELECT ID, NAME FROM UV_INSERT_SRC");
        execute("INSERT INTO UV_INSERT_VISIBLE (ID, NAME) VALUES (2, 'beta'), (3, 'gamma')");
        assertEquals(2, select("SELECT * FROM UV_INSERT_VISIBLE").size());
    }

    @Test
    void insertThroughViewSurvivesRestart() {
        execute("CREATE VIEW UV_INSERT_RESTART AS SELECT ID, NAME FROM UV_INSERT_SRC");
        execute("INSERT INTO UV_INSERT_RESTART (ID, NAME) VALUES (4, 'delta')");
        database.close();
        database = new Database(tempDir.toString());
        List<Map<String, Object>> rows = select("SELECT * FROM UV_INSERT_SRC WHERE ID = 4");
        assertEquals(1, rows.size());
        assertEquals("delta", value(rows.get(0), "NAME"));
    }

    @Test
    void insertIntoRegularTableIsUnaffected() {
        execute("INSERT INTO UV_INSERT_SRC (ID, NAME) VALUES (5, 'plain')");
        assertEquals(1, select("SELECT * FROM UV_INSERT_SRC").size());
    }
}
