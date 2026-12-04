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
class UpdatableViewDeleteTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        execute("CREATE TABLE UV_DEL_SRC (ID LONG PRIMARY KEY, NAME STRING)");
        execute("INSERT INTO UV_DEL_SRC (ID, NAME) VALUES (1, 'a'), (2, 'b'), (3, 'c')");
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

    @Test
    void deleteThroughViewRemovesUnderlyingRow() {
        execute("CREATE VIEW UV_DEL_V AS SELECT ID, NAME FROM UV_DEL_SRC");
        execute("DELETE FROM UV_DEL_V WHERE ID = 2");
        assertEquals(2, select("SELECT * FROM UV_DEL_SRC").size());
        assertEquals(0, select("SELECT * FROM UV_DEL_SRC WHERE ID = 2").size());
    }

    @Test
    void deleteThroughFilteredViewKeepsInvisibleRows() {
        execute("CREATE VIEW UV_DEL_FILTERED AS SELECT ID, NAME FROM UV_DEL_SRC WHERE ID > 1");
        execute("DELETE FROM UV_DEL_FILTERED");
        List<Map<String, Object>> rows = select("SELECT * FROM UV_DEL_SRC");
        assertEquals(1, rows.size());
    }
}
