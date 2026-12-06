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
class CallFunctionTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        execute("CREATE FUNCTION add(a INT, b INT) RETURNS INT LANGUAGE SQL AS $$ SELECT a + b $$");
        execute("CREATE TABLE T_FUNC (ID LONG PRIMARY KEY, SCORE INTEGER)");
        execute("INSERT INTO T_FUNC (ID, SCORE) VALUES (1, 5)");
        execute("INSERT INTO T_FUNC (ID, SCORE) VALUES (2, 7)");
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
    void constantArguments() {
        assertEquals(3L, ((Number) select("SELECT add(1, 2)").get(0).values().iterator().next()).longValue());
        assertEquals(3L, ((Number) select("SELECT add(1, 2) AS total").get(0).get("total")).longValue());
    }

    @Test
    void columnArgumentsInProjection() {
        List<Map<String, Object>> rows = select("SELECT add(ID, SCORE) AS total FROM T_FUNC ORDER BY ID");
        assertEquals(2, rows.size());
        assertEquals(6L, ((Number) rows.get(0).get("total")).longValue());
        assertEquals(9L, ((Number) rows.get(1).get("total")).longValue());
    }

    @Test
    void columnArgumentsInWhere() {
        List<Map<String, Object>> rows = select("SELECT ID FROM T_FUNC WHERE add(SCORE, 2) > 8");
        assertEquals(1, rows.size());
        assertEquals(2L, ((Number) rows.get(0).get("ID")).longValue());
    }
}
