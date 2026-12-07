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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("query")
class ImmutableInliningTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE FUNCTION add(a INT, b INT) RETURNS INT LANGUAGE SQL IMMUTABLE "
                + "AS $$ SELECT a + b $$", null);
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

    @Test
    void explainShowsInlinedConstant() {
        Object result = database.executeQuery("EXPLAIN SELECT add(1, 2)", null);
        assertNotNull(result);
        String plan = String.valueOf(result);
        assertTrue(plan.contains("SELECT 3"), plan);
        assertTrue(plan.contains("Inlined: true"), plan);
    }

    @Test
    void inlinedCallStillReturnsConstant() {
        assertEquals(3L, ((Number) select("SELECT add(1, 2)").get(0).values().iterator().next()).longValue());
        assertEquals(3L, ((Number) select("SELECT add(1, 2) AS total").get(0).get("total")).longValue());
    }
}
