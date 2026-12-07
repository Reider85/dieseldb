package diesel;

import diesel.function.FunctionNotFoundException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("query")
class FunctionPersistenceTest {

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

    private Object scalar(String sql) {
        return select(sql).get(0).values().iterator().next();
    }

    @Test
    void functionSurvivesRestart() {
        database = new Database(tempDir.toString());
        execute("CREATE FUNCTION add(a INT, b INT) RETURNS INT LANGUAGE SQL AS $$ SELECT a + b $$");
        database.close();
        database = new Database(tempDir.toString());
        assertEquals(3L, ((Number) scalar("SELECT add(1, 2)")).longValue());
    }

    @Test
    void volatilitySurvivesRestart() {
        database = new Database(tempDir.toString());
        execute("CREATE FUNCTION add(a INT, b INT) RETURNS INT LANGUAGE SQL IMMUTABLE AS $$ SELECT a + b $$");
        database.close();
        database = new Database(tempDir.toString());
        String plan = String.valueOf(database.executeQuery("EXPLAIN SELECT add(1, 2)", null));
        assertTrue(plan.contains("SELECT 3"), plan);
        assertTrue(plan.contains("Inlined: true"), plan);
    }

    @Test
    void dropSurvivesRestart() {
        database = new Database(tempDir.toString());
        execute("CREATE FUNCTION add(a INT, b INT) RETURNS INT LANGUAGE SQL AS $$ SELECT a + b $$");
        execute("DROP FUNCTION add(INT, INT)");
        database.close();
        database = new Database(tempDir.toString());
        assertThrows(FunctionNotFoundException.class, () -> select("SELECT add(1, 2)"));
    }
}
