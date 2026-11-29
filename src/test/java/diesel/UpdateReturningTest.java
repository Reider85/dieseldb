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
class UpdateReturningTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery(
                "CREATE TABLE returning_upd (id LONG PRIMARY KEY, name STRING, val LONG)", null);
        database.executeQuery("INSERT INTO returning_upd (id, name, val) VALUES (1, 'A', 10)", null);
        database.executeQuery("INSERT INTO returning_upd (id, name, val) VALUES (2, 'B', 20)", null);
        database.executeQuery("INSERT INTO returning_upd (id, name, val) VALUES (3, 'C', 30)", null);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void returningStarReturnsChangedValues() {
        List<Map<String, Object>> rows = returning(
                "UPDATE returning_upd SET val = 99 WHERE id = 1 RETURNING *");
        assertEquals(1, rows.size());
        assertEquals(List.of("id", "name", "val"), List.copyOf(rows.get(0).keySet()));
        assertEquals(1L, ((Number) rows.get(0).get("id")).longValue());
        assertEquals("A", rows.get(0).get("name"));
        assertEquals(99L, ((Number) rows.get(0).get("val")).longValue());
        assertEquals(99L, ((Number) selectRow(1).get("val")).longValue());
    }

    @Test
    void returningNamedColumnsKeepsRequestedOrder() {
        List<Map<String, Object>> rows = returning(
                "UPDATE returning_upd SET name = 'Z' WHERE id = 2 RETURNING val, name");
        assertEquals(1, rows.size());
        assertEquals(List.of("val", "name"), List.copyOf(rows.get(0).keySet()));
        assertEquals("Z", rows.get(0).get("name"));
    }

    @Test
    void returningMultipleChangedRows() {
        List<Map<String, Object>> rows = returning(
                "UPDATE returning_upd SET val = 0 WHERE id IN (1, 3) RETURNING id, val");
        assertEquals(2, rows.size());
        assertTrue(rows.stream().anyMatch(r -> ((Number) r.get("id")).longValue() == 1L));
        assertTrue(rows.stream().anyMatch(r -> ((Number) r.get("id")).longValue() == 3L));
        assertTrue(rows.stream().allMatch(r -> ((Number) r.get("val")).longValue() == 0L));
    }

    @Test
    void noMatchingRowsReturnsEmptyList() {
        List<Map<String, Object>> rows = returning(
                "UPDATE returning_upd SET val = 5 WHERE id = 999 RETURNING *");
        assertTrue(rows.isEmpty());
    }

    @Test
    void returningLiteralInSetIsNotAClause() {
        Object result = database.executeQuery(
                "UPDATE returning_upd SET name = 'RETURNING' WHERE id = 1", null);
        assertNull(result);
        assertEquals("RETURNING", selectRow(1).get("name"));
    }

    private List<Map<String, Object>> returning(String sql) {
        Object result = database.executeQuery(sql, null);
        assertNotNull(result, "RETURNING must produce rows, got null");
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows = (List<Map<String, Object>>) result;
        return rows;
    }

    private Map<String, Object> selectRow(long id) {
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows = (List<Map<String, Object>>) database.executeQuery(
                "SELECT * FROM returning_upd WHERE id = " + id, null);
        assertEquals(1, rows.size());
        return rows.get(0);
    }
}
