package diesel;

import diesel.function.FunctionNotFoundException;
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
class DropFunctionTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        execute("CREATE FUNCTION add(a INT, b INT) RETURNS INT LANGUAGE SQL AS $$ SELECT a + b $$");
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
    void droppedFunctionIsNotFound() {
        execute("DROP FUNCTION add(INT, INT)");
        assertThrows(FunctionNotFoundException.class, () -> select("SELECT add(1, 2)"));
    }

    @Test
    void droppingUnknownSignatureFails() {
        assertThrows(FunctionNotFoundException.class, () -> execute("DROP FUNCTION add(INT)"));
        assertEquals(3L, ((Number) select("SELECT add(1, 2)").get(0).values().iterator().next()).longValue());
    }
}
