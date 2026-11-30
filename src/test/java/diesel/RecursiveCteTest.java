package diesel;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("query")
class RecursiveCteTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE RCTREE (id LONG PRIMARY KEY, parent_id LONG)", null);
        StringBuilder insert = new StringBuilder("INSERT INTO RCTREE (id, parent_id) VALUES ");
        for (int id = 1; id <= 1000; id++) {
            if (id > 1) {
                insert.append(", ");
            }
            insert.append('(').append(id).append(", ").append(id / 2).append(')');
        }
        database.executeQuery(insert.toString(), null);
        database.executeQuery("CREATE INDEX idx_rctree_parent ON RCTREE(parent_id)", null);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void descendantsOfRootReturnWholeTree() {
        long start = System.nanoTime();
        List<Map<String, Object>> rows = select(
                "WITH RECURSIVE subtree AS ("
                        + "SELECT id, parent_id FROM RCTREE WHERE id = 1 "
                        + "UNION ALL "
                        + "SELECT id, parent_id FROM RCTREE "
                        + "WHERE parent_id IN (SELECT id FROM subtree)) "
                        + "SELECT id FROM subtree");
        long elapsedMs = (System.nanoTime() - start) / 1_000_000;

        assertEquals(1000, rows.size());
        Set<Long> ids = new HashSet<>();
        for (Map<String, Object> row : rows) {
            ids.add(((Number) row.get("id")).longValue());
        }
        assertEquals(1000, ids.size());
        assertTrue(ids.contains(1000L));
        assertTrue(elapsedMs < 1000, "recursive CTE took " + elapsedMs + " ms");
    }

    @Test
    void recursiveTermReadsEarlierCteDefinition() {
        List<Map<String, Object>> rows = select(
                "WITH RECURSIVE root AS (SELECT id, parent_id FROM RCTREE WHERE id = 1), "
                        + "subtree AS (SELECT id, parent_id FROM root "
                        + "UNION ALL "
                        + "SELECT id, parent_id FROM RCTREE "
                        + "WHERE parent_id IN (SELECT id FROM subtree)) "
                        + "SELECT id FROM subtree");

        assertEquals(1000, rows.size());
    }

    @Test
    void recursiveKeywordAllowsNonRecursiveCte() {
        List<Map<String, Object>> rows = select(
                "WITH RECURSIVE single AS (SELECT id FROM RCTREE WHERE id = 42) "
                        + "SELECT id FROM single");

        assertEquals(1, rows.size());
        assertEquals(42L, ((Number) rows.get(0).get("id")).longValue());
    }

    private List<Map<String, Object>> select(String sql) {
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows = (List<Map<String, Object>>) database.executeQuery(sql, null);
        return rows;
    }
}
