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
class CreateFunctionTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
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
    void createAndCallFunction() {
        execute("CREATE FUNCTION plus1(a INT) RETURNS INT LANGUAGE SQL AS $$ SELECT a + 1 $$");
        assertEquals(2L, ((Number) select("SELECT plus1(1)").get(0).values().iterator().next()).longValue());
    }

    @Test
    void createFunctionWithReturnTypeString() {
        execute("CREATE FUNCTION shout(a STRING) RETURNS STRING LANGUAGE SQL AS $$ SELECT a $$");
        assertEquals("hey", select("SELECT shout('hey') AS result").get(0).get("result"));
    }
}
