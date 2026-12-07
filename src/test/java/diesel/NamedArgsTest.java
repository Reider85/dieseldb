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
class NamedArgsTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE FUNCTION add(a INT, b INT) RETURNS INT LANGUAGE SQL AS $$ SELECT a + b $$", null);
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

    private long scalar(String sql) {
        return ((Number) select(sql).get(0).values().iterator().next()).longValue();
    }

    private Object value(Map<String, Object> row, String column) {
        for (Map.Entry<String, Object> entry : row.entrySet()) {
            if (entry.getKey().equalsIgnoreCase(column)) {
                return entry.getValue();
            }
        }
        throw new AssertionError("Column not found: " + column + " in " + row);
    }

    @Test
    void namedArgumentsAreReordered() {
        assertEquals(3L, scalar("SELECT add(b := 2, a := 1)"));
    }

    @Test
    void namedArgumentsWithColumnArgument() {
        database.executeQuery("CREATE TABLE t(id INTEGER, v INTEGER)", null);
        database.executeQuery("INSERT INTO t (id, v) VALUES (1, 7)", null);
        List<Map<String, Object>> rows = select("SELECT id, add(b := 2, a := v) AS result FROM t");
        assertEquals(1, rows.size());
        assertEquals(9L, ((Number) value(rows.get(0), "result")).longValue());
    }

    @Test
    void positionalAndNamedArgumentsCanBeMixed() {
        assertEquals(3L, scalar("SELECT add(1, b := 2)"));
    }

    @Test
    void unknownNamedArgumentFails() {
        assertThrows(IllegalArgumentException.class, () -> select("SELECT add(c := 2, a := 1)"));
    }
}
