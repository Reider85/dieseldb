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
class CteInsertSelectTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE CTE_SRC (id LONG PRIMARY KEY, val LONG)", null);
        database.executeQuery("CREATE TABLE CTE_DST (id LONG PRIMARY KEY, val LONG)", null);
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
    void insertSelectReadsCte() {
        database.executeQuery(
                "WITH picked AS (SELECT id, val FROM CTE_SRC WHERE val >= 20) "
                        + "INSERT INTO CTE_DST (id, val) SELECT id, val FROM picked", null);

        List<Map<String, Object>> rows = select("SELECT id, val FROM CTE_DST");
        assertEquals(2, rows.size());
        assertEquals(2L, ((Number) rows.get(0).get("id")).longValue());
        assertEquals(3L, ((Number) rows.get(1).get("id")).longValue());
    }

    @Test
    void insertSelectWorksWithoutCte() {
        database.executeQuery("INSERT INTO CTE_DST (id, val) SELECT id, val FROM CTE_SRC WHERE val = 10", null);

        List<Map<String, Object>> rows = select("SELECT id, val FROM CTE_DST");
        assertEquals(1, rows.size());
        assertEquals(1L, ((Number) rows.get(0).get("id")).longValue());
    }

    private List<Map<String, Object>> select(String sql) {
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows = (List<Map<String, Object>>) database.executeQuery(sql, null);
        return rows;
    }
}
