package diesel;

import diesel.view.CheckOptionViolationException;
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
class CheckOptionTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        execute("CREATE TABLE CO_SRC (ID LONG PRIMARY KEY, NAME STRING)");
        execute("INSERT INTO CO_SRC (ID, NAME) VALUES (2, 'a')");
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
    void insertViolatingViewWhereIsRejected() {
        execute("CREATE VIEW CO_V AS SELECT ID, NAME FROM CO_SRC WHERE ID > 1 WITH CHECK OPTION");
        assertThrows(CheckOptionViolationException.class,
                () -> execute("INSERT INTO CO_V (ID, NAME) VALUES (0, 'bad')"));
        assertEquals(0, select("SELECT * FROM CO_SRC WHERE ID = 0").size());
    }

    @Test
    void insertSatisfyingViewWhereCreatesUnderlyingRow() {
        execute("CREATE VIEW CO_V AS SELECT ID, NAME FROM CO_SRC WHERE ID > 1 WITH CHECK OPTION");
        execute("INSERT INTO CO_V (ID, NAME) VALUES (5, 'good')");
        List<Map<String, Object>> rows = select("SELECT * FROM CO_SRC WHERE ID = 5");
        assertEquals(1, rows.size());
        assertEquals("good", value(rows.get(0), "NAME"));
        assertEquals(2, select("SELECT * FROM CO_V").size());
    }

    @Test
    void updateViolatingViewWhereIsRejectedAndLeavesRowUnchanged() {
        execute("CREATE VIEW CO_V AS SELECT ID, NAME FROM CO_SRC WHERE ID > 1 WITH CHECK OPTION");
        assertThrows(CheckOptionViolationException.class,
                () -> execute("UPDATE CO_V SET ID = 0 WHERE ID = 2"));
        assertEquals(1, select("SELECT * FROM CO_SRC WHERE ID = 2").size());
        assertEquals(0, select("SELECT * FROM CO_SRC WHERE ID = 0").size());
    }

    @Test
    void qualifiedViewWhereIsCheckedAgainstInsertedRow() {
        execute("CREATE VIEW CO_QUAL AS SELECT ID, NAME FROM CO_SRC WHERE co_src.id > 1 WITH CHECK OPTION");
        assertThrows(CheckOptionViolationException.class,
                () -> execute("INSERT INTO CO_QUAL (ID, NAME) VALUES (1, 'low')"));
        execute("INSERT INTO CO_QUAL (ID, NAME) VALUES (6, 'upper')");
        assertEquals(1, select("SELECT * FROM CO_SRC WHERE ID = 6").size());
    }

    @Test
    void checkOptionSurvivesRestart() {
        execute("CREATE VIEW CO_RESTART AS SELECT ID, NAME FROM CO_SRC WHERE ID > 1 WITH CHECK OPTION");
        database.close();
        database = new Database(tempDir.toString());
        assertThrows(CheckOptionViolationException.class,
                () -> execute("INSERT INTO CO_RESTART (ID, NAME) VALUES (0, 'bad')"));
        assertEquals(0, select("SELECT * FROM CO_SRC WHERE ID = 0").size());
    }

    @Test
    void viewWithoutCheckOptionAcceptsViolatingInsert() {
        execute("CREATE VIEW CO_PLAIN AS SELECT ID, NAME FROM CO_SRC WHERE ID > 1");
        execute("INSERT INTO CO_PLAIN (ID, NAME) VALUES (0, 'plain')");
        assertEquals(1, select("SELECT * FROM CO_SRC WHERE ID = 0").size());
    }
}
