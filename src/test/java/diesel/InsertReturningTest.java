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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("query")
class InsertReturningTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery(
                "CREATE TABLE returning_ins (id LONG PRIMARY KEY, name STRING, val LONG)", null);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void returningStarReturnsAllInsertedColumns() {
        List<Map<String, Object>> rows = returning(
                "INSERT INTO returning_ins (id, name, val) VALUES (1, 'Alice', 10) RETURNING *");
        assertEquals(1, rows.size());
        assertEquals(List.of("id", "name", "val"), List.copyOf(rows.get(0).keySet()));
        assertEquals(1L, ((Number) rows.get(0).get("id")).longValue());
        assertEquals("Alice", rows.get(0).get("name"));
        assertEquals(10L, ((Number) rows.get(0).get("val")).longValue());
    }

    @Test
    void returningNamedColumnsKeepsRequestedOrder() {
        List<Map<String, Object>> rows = returning(
                "INSERT INTO returning_ins (id, name, val) VALUES (1, 'Alice', 10) RETURNING val, id");
        assertEquals(1, rows.size());
        assertEquals(List.of("val", "id"), List.copyOf(rows.get(0).keySet()));
        assertEquals(10L, ((Number) rows.get(0).get("val")).longValue());
    }

    @Test
    void returningMultipleRowsFromValuesBatch() {
        List<Map<String, Object>> rows = returning(
                "INSERT INTO returning_ins (id, name, val) VALUES (1, 'A', 1), (2, 'B', 2) RETURNING id, name");
        assertEquals(2, rows.size());
        assertEquals(1L, ((Number) rows.get(0).get("id")).longValue());
        assertEquals("B", rows.get(1).get("name"));
    }

    @Test
    void upsertDoUpdateReturnsUpdatedRow() {
        database.executeQuery("INSERT INTO returning_ins (id, name, val) VALUES (1, 'old', 5)", null);
        List<Map<String, Object>> rows = returning(
                "INSERT INTO returning_ins (id, name, val) VALUES (1, 'new', 7) "
                        + "ON CONFLICT (id) DO UPDATE SET name = EXCLUDED.name, val = EXCLUDED.val "
                        + "RETURNING id, name, val");
        assertEquals(1, rows.size());
        assertEquals("new", rows.get(0).get("name"));
        assertEquals(7L, ((Number) rows.get(0).get("val")).longValue());
    }

    @Test
    void upsertDoNothingReturnsNoRows() {
        database.executeQuery("INSERT INTO returning_ins (id, name, val) VALUES (1, 'old', 5)", null);
        List<Map<String, Object>> rows = returning(
                "INSERT INTO returning_ins (id, name, val) VALUES (1, 'new', 7) "
                        + "ON CONFLICT (id) DO NOTHING RETURNING *");
        assertTrue(rows.isEmpty());
        List<Map<String, Object>> stored = selectAll();
        assertEquals(1, stored.size());
        assertEquals("old", stored.get(0).get("name"));
    }

    @Test
    void returningLiteralInValuesIsNotAClause() {
        Object result = database.executeQuery(
                "INSERT INTO returning_ins (id, name, val) VALUES (2, 'RETURNING', 3)", null);
        assertNull(result);
        assertEquals("RETURNING", selectAll().get(0).get("name"));
    }

    @Test
    void unknownReturningColumnIsRejected() {
        RuntimeException error = assertThrows(RuntimeException.class, () -> database.executeQuery(
                "INSERT INTO returning_ins (id, name, val) VALUES (1, 'A', 1) RETURNING missing", null));
        assertTrue(error.getMessage().contains(ErrorMessages.UNKNOWN_COLUMN_PREFIX), error.getMessage());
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
                (List<Map<String, Object>>) database.executeQuery("SELECT * FROM returning_ins", null);
        return rows;
    }
}
