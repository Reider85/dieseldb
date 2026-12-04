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
class UpdatableViewUpdateTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        execute("CREATE TABLE UV_UPD_SRC (ID LONG PRIMARY KEY, NAME STRING)");
        execute("INSERT INTO UV_UPD_SRC (ID, NAME) VALUES (1, 'a'), (2, 'b'), (3, 'c')");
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

    private String nameFor(long id) {
        List<Map<String, Object>> rows = select("SELECT NAME FROM UV_UPD_SRC WHERE ID = " + id);
        return rows.isEmpty() ? null : String.valueOf(value(rows.get(0), "NAME"));
    }

    @Test
    void updateThroughViewChangesUnderlyingRows() {
        execute("CREATE VIEW UV_UPD_V AS SELECT ID, NAME FROM UV_UPD_SRC");
        execute("UPDATE UV_UPD_V SET NAME = 'changed' WHERE ID = 2");
        assertEquals("a", nameFor(1));
        assertEquals("changed", nameFor(2));
        assertEquals("c", nameFor(3));
    }

    @Test
    void updateThroughFilteredViewOnlyAffectsVisibleRows() {
        execute("CREATE VIEW UV_UPD_FILTERED AS SELECT ID, NAME FROM UV_UPD_SRC WHERE ID > 1");
        execute("UPDATE UV_UPD_FILTERED SET NAME = 'x'");
        assertEquals("a", nameFor(1));
        assertEquals("x", nameFor(2));
        assertEquals("x", nameFor(3));
    }

    @Test
    void updateCombinesViewConditionWithDmlCondition() {
        execute("CREATE VIEW UV_UPD_BOTH AS SELECT ID, NAME FROM UV_UPD_SRC WHERE ID > 1");
        execute("UPDATE UV_UPD_BOTH SET NAME = 'y' WHERE ID < 3");
        assertEquals("a", nameFor(1));
        assertEquals("y", nameFor(2));
        assertEquals("c", nameFor(3));
    }
}
