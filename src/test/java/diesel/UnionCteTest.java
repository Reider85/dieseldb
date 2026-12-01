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
class UnionCteTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE UC_A (id LONG PRIMARY KEY)", null);
        database.executeQuery("CREATE TABLE UC_B (id LONG PRIMARY KEY)", null);
        database.executeQuery("INSERT INTO UC_A (id) VALUES (1), (2), (3)", null);
        database.executeQuery("INSERT INTO UC_B (id) VALUES (2), (3), (4)", null);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void cteCanBeReferencedFromUnionBranch() {
        List<Map<String, Object>> rows = select(
                "WITH c AS (SELECT id FROM UC_A) SELECT id FROM c UNION ALL SELECT id FROM UC_B");

        assertEquals(6, rows.size());
    }

    @Test
    void branchMayContainSubquery() {
        List<Map<String, Object>> rows = select(
                "SELECT id FROM UC_A WHERE id IN (SELECT id FROM UC_B) UNION ALL SELECT id FROM UC_B");

        assertEquals(5, rows.size());
    }

    @Test
    void unionCanBeCteBody() {
        List<Map<String, Object>> rows = select(
                "WITH combined AS (SELECT id FROM UC_A UNION ALL SELECT id FROM UC_B) "
                        + "SELECT COUNT(*) AS n FROM combined");

        assertEquals(1, rows.size());
        assertEquals(6L, ((Number) rows.get(0).get("n")).longValue());
    }

    private List<Map<String, Object>> select(String sql) {
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows = (List<Map<String, Object>>) database.executeQuery(sql, null);
        return rows;
    }
}
