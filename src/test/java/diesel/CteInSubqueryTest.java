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
class CteInSubqueryTest {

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
    void cteReferencedFromInSubquery() {
        List<Map<String, Object>> rows = select(
                "WITH top AS (SELECT id FROM CTE_SRC WHERE val > 15) "
                        + "SELECT id FROM CTE_SRC WHERE id IN (SELECT id FROM top)");

        assertEquals(2, rows.size());
    }

    @Test
    void cteBodyContainsSubquery() {
        List<Map<String, Object>> rows = select(
                "WITH nested AS (SELECT id FROM CTE_SRC "
                        + "WHERE id IN (SELECT id FROM CTE_SRC WHERE val >= 20)) "
                        + "SELECT id FROM nested");

        assertEquals(2, rows.size());
    }

    @Test
    void scalarSubqueryReadsCte() {
        List<Map<String, Object>> rows = select(
                "WITH maxval AS (SELECT MAX(val) AS m FROM CTE_SRC) "
                        + "SELECT id FROM CTE_SRC WHERE val = (SELECT m FROM maxval)");

        assertEquals(1, rows.size());
        assertEquals(3L, ((Number) rows.get(0).get("id")).longValue());
    }

    private List<Map<String, Object>> select(String sql) {
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows = (List<Map<String, Object>>) database.executeQuery(sql, null);
        return rows;
    }
}
