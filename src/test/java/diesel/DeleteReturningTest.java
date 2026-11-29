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
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("query")
class DeleteReturningTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery(
                "CREATE TABLE returning_del (id LONG PRIMARY KEY, name STRING, val LONG)", null);
        database.executeQuery("INSERT INTO returning_del (id, name, val) VALUES (1, 'A', 10)", null);
        database.executeQuery("INSERT INTO returning_del (id, name, val) VALUES (2, 'B', 20)", null);
        database.executeQuery("INSERT INTO returning_del (id, name, val) VALUES (3, 'C', 30)", null);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void returningStarReturnsDeletedRow() {
        List<Map<String, Object>> rows = returning(
                "DELETE FROM returning_del WHERE id = 1 RETURNING *");
        assertEquals(1, rows.size());
        assertEquals(List.of("id", "name", "val"), List.copyOf(rows.get(0).keySet()));
        assertEquals(1L, ((Number) rows.get(0).get("id")).longValue());
        assertEquals("A", rows.get(0).get("name"));
        assertEquals(10L, ((Number) rows.get(0).get("val")).longValue());
        assertEquals(2, selectAll().size());
    }

    @Test
    void returningNamedColumnsKeepsRequestedOrder() {
        List<Map<String, Object>> rows = returning(
                "DELETE FROM returning_del WHERE id = 2 RETURNING val, id");
        assertEquals(1, rows.size());
        assertEquals(List.of("val", "id"), List.copyOf(rows.get(0).keySet()));
        assertEquals(20L, ((Number) rows.get(0).get("val")).longValue());
    }

    @Test
    void returningMultipleDeletedRows() {
        List<Map<String, Object>> rows = returning(
                "DELETE FROM returning_del WHERE id IN (1, 3) RETURNING id");
        assertEquals(2, rows.size());
        assertTrue(rows.stream().anyMatch(r -> ((Number) r.get("id")).longValue() == 1L));
        assertTrue(rows.stream().anyMatch(r -> ((Number) r.get("id")).longValue() == 3L));
        assertEquals(1, selectAll().size());
    }

    @Test
    void noMatchingRowsReturnsEmptyList() {
        List<Map<String, Object>> rows = returning(
                "DELETE FROM returning_del WHERE id = 999 RETURNING *");
        assertTrue(rows.isEmpty());
        assertEquals(3, selectAll().size());
    }

    @Test
    void returningLiteralInWhereIsNotAClause() {
        Object result = database.executeQuery(
                "DELETE FROM returning_del WHERE name = 'RETURNING'", null);
        assertNull(result);
        assertEquals(3, selectAll().size());
    }

    private List<Map<String, Object>> returning(String sql) {
        Object result = database.executeQuery(sql, null);
        assertNotNull(result, "RETURNING must produce rows, got null");
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows = (List<Map<String, Object>>) result;
        return rows;
    }

    private List<Map<String, Object>> selectAll() {
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows =
                (List<Map<String, Object>>) database.executeQuery("SELECT * FROM returning_del", null);
        return rows;
    }
}
