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
class ExcludedTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery(
                "CREATE TABLE excluded_rows (id LONG PRIMARY KEY, cnt LONG, name STRING)", null);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void excludedColumnsAreUsableInSetWithArithmetic() {
        database.executeQuery("INSERT INTO excluded_rows (id, cnt, name) VALUES (1, 0, 'old')", null);

        database.executeQuery("INSERT INTO excluded_rows (id, cnt, name) VALUES (1, 5, 'new') "
                + "ON CONFLICT (id) DO UPDATE SET cnt = EXCLUDED.cnt + 1, name = EXCLUDED.name", null);

        Map<String, Object> row = selectAll().get(0);
        assertEquals(6L, ((Number) row.get("cnt")).longValue());
        assertEquals("new", row.get("name"));
    }

    @Test
    void existingColumnReferenceCanBeIncremented() {
        database.executeQuery("INSERT INTO excluded_rows (id, cnt, name) VALUES (1, 10, 'keep')", null);

        database.executeQuery("INSERT INTO excluded_rows (id, cnt, name) VALUES (1, 99, 'discard') "
                + "ON CONFLICT (id) DO UPDATE SET cnt = cnt + 1", null);

        Map<String, Object> row = selectAll().get(0);
        assertEquals(11L, ((Number) row.get("cnt")).longValue());
        assertEquals("keep", row.get("name"));
    }

    private List<Map<String, Object>> selectAll() {
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows =
                (List<Map<String, Object>>) database.executeQuery("SELECT * FROM excluded_rows", null);
        return rows;
    }
}
