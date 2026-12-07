package diesel;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

@Tag("query")
class DefaultArgsTest {

    @TempDir
    Path tempDir;

    private Database database;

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

    private long scalar(String sql) {
        return ((Number) select(sql).get(0).values().iterator().next()).longValue();
    }

    private void createFunctionWithDefault() {
        database = new Database(tempDir.toString());
        execute("CREATE FUNCTION f(a INT, b INT DEFAULT 10) RETURNS INT LANGUAGE SQL AS $$ SELECT a + b $$");
    }

    @Test
    void defaultArgumentIsUsedWhenOmitted() {
        createFunctionWithDefault();
        assertEquals(15L, scalar("SELECT f(5)"));
    }

    @Test
    void explicitArgumentOverridesDefault() {
        createFunctionWithDefault();
        assertEquals(6L, scalar("SELECT f(5, 1)"));
    }

    @Test
    void namedArgumentOverridesDefault() {
        createFunctionWithDefault();
        assertEquals(8L, scalar("SELECT f(b := 3, a := 5)"));
    }

    @Test
    void defaultArgumentSurvivesRestart() {
        createFunctionWithDefault();
        database.close();
        database = new Database(tempDir.toString());
        assertEquals(15L, scalar("SELECT f(5)"));
    }

    @Test
    void functionWithOnlyDefaultsCanBeCalledWithoutArguments() {
        database = new Database(tempDir.toString());
        execute("CREATE FUNCTION g(a INT DEFAULT 2, b INT DEFAULT 3) RETURNS INT LANGUAGE SQL AS $$ SELECT a + b $$");
        assertEquals(5L, scalar("SELECT g()"));
    }
}
