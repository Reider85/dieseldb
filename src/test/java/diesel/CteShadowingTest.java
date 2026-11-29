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
class CteShadowingTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE CTE_SRC (id LONG PRIMARY KEY, val LONG)", null);
        database.executeQuery("INSERT INTO CTE_SRC (id, val) VALUES (1, 10)", null);
        database.executeQuery("INSERT INTO CTE_SRC (id, val) VALUES (2, 20)", null);
        database.executeQuery("INSERT INTO CTE_SRC (id, val) VALUES (3, 30)", null);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void innerCteShadowsOuterInNestedWith() {
        List<Map<String, Object>> rows = select(
                "WITH x AS (SELECT id FROM CTE_SRC WHERE val = 10), "
                        + "y AS (WITH x AS (SELECT id FROM CTE_SRC WHERE val = 30) SELECT id FROM x) "
                        + "SELECT id FROM y");

        assertEquals(1, rows.size());
        assertEquals(3L, ((Number) rows.get(0).get("id")).longValue());
    }

    @Test
    void outerCteRemainsVisibleAfterNestedScope() {
        List<Map<String, Object>> rows = select(
                "WITH x AS (SELECT id, val FROM CTE_SRC WHERE val = 10), "
                        + "y AS (WITH x AS (SELECT id FROM CTE_SRC WHERE val = 30) SELECT id FROM x) "
                        + "SELECT id, val FROM x");

        assertEquals(1, rows.size());
        assertEquals(1L, ((Number) rows.get(0).get("id")).longValue());
        assertEquals(10L, ((Number) rows.get(0).get("val")).longValue());
    }

    private List<Map<String, Object>> select(String sql) {
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows = (List<Map<String, Object>>) database.executeQuery(sql, null);
        return rows;
    }
}
