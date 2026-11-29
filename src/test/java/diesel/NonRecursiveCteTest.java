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
class NonRecursiveCteTest {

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
    void singleCteResolves() {
        List<Map<String, Object>> rows = select(
                "WITH high AS (SELECT id, val FROM CTE_SRC WHERE val > 15) SELECT id, val FROM high");

        assertEquals(2, rows.size());
        assertEquals(2L, ((Number) rows.get(0).get("id")).longValue());
        assertEquals(3L, ((Number) rows.get(1).get("id")).longValue());
    }

    @Test
    void threeCtesResolveInOrder() {
        List<Map<String, Object>> rows = select(
                "WITH a AS (SELECT id, val FROM CTE_SRC), "
                        + "b AS (SELECT id, val FROM a WHERE val >= 20), "
                        + "c AS (SELECT id, val FROM b WHERE val < 30) "
                        + "SELECT id, val FROM c");

        assertEquals(1, rows.size());
        assertEquals(2L, ((Number) rows.get(0).get("id")).longValue());
        assertEquals(20L, ((Number) rows.get(0).get("val")).longValue());
    }

    @Test
    void cteCanBeReferencedMoreThanOnce() {
        List<Map<String, Object>> rows = select(
                "WITH vals AS (SELECT id, val FROM CTE_SRC) "
                        + "SELECT id FROM vals WHERE id IN (SELECT id FROM vals WHERE val >= 20)");

        assertEquals(2, rows.size());
    }

    private List<Map<String, Object>> select(String sql) {
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows = (List<Map<String, Object>>) database.executeQuery(sql, null);
        return rows;
    }
}
