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
class OverloadTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        execute("CREATE FUNCTION f(a INT) RETURNS INT LANGUAGE SQL AS $$ SELECT a + 1 $$");
        execute("CREATE FUNCTION f(a INT, b INT) RETURNS INT LANGUAGE SQL AS $$ SELECT a + b $$");
        execute("CREATE FUNCTION g(a INT) RETURNS INT LANGUAGE SQL AS $$ SELECT a + 10 $$");
        execute("CREATE FUNCTION g(a STRING) RETURNS STRING LANGUAGE SQL AS $$ SELECT a $$");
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

    private Object scalar(String sql) {
        return select(sql).get(0).values().iterator().next();
    }

    @Test
    void resolvesByArgumentCount() {
        assertEquals(2L, ((Number) scalar("SELECT f(1)")).longValue());
        assertEquals(3L, ((Number) scalar("SELECT f(1, 2)")).longValue());
    }

    @Test
    void resolvesByArgumentType() {
        assertEquals(11L, ((Number) scalar("SELECT g(1)")).longValue());
        assertEquals("x", scalar("SELECT g('x')"));
    }
}
