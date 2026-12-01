package diesel;

import diesel.constraint.ForeignKeyViolationException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

@Tag("query")
class FkUpdateParentTest {
    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE U_PARENT (id LONG PRIMARY KEY, name STRING)", null);
        database.executeQuery("CREATE TABLE U_CHILD (id LONG PRIMARY KEY, parent_id LONG, "
                + "FOREIGN KEY (parent_id) REFERENCES U_PARENT(id) ON UPDATE NO ACTION)", null);
        database.executeQuery("INSERT INTO U_PARENT (id, name) VALUES (1, 'p1'), (2, 'p2')", null);
        database.executeQuery("INSERT INTO U_CHILD (id, parent_id) VALUES (1, 1)", null);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void updateParentKeyWithChildrenThrows() {
        assertThrows(ForeignKeyViolationException.class,
                () -> database.executeQuery("UPDATE U_PARENT SET id = 10 WHERE id = 1", null));
        assertEquals(2, select("SELECT id FROM U_PARENT").size());
        assertEquals(1L, idOf(select("SELECT id FROM U_PARENT"), 1L));
    }

    @Test
    void updateNonKeyParentColumnSucceeds() {
        database.executeQuery("UPDATE U_PARENT SET name = 'renamed' WHERE id = 1", null);
        List<Map<String, Object>> rows = select("SELECT id, name FROM U_PARENT");
        assertEquals("renamed", rows.stream()
                .filter(row -> id(row) == 1L)
                .map(row -> row.get("name"))
                .findFirst().orElse(null));
    }

    @Test
    void updateParentKeyWithoutChildrenSucceeds() {
        database.executeQuery("UPDATE U_PARENT SET id = 20 WHERE id = 2", null);
        List<Map<String, Object>> rows = select("SELECT id FROM U_PARENT");
        assertEquals(2, rows.size());
        assertEquals(20L, idOf(rows, 20L));
    }

    @Test
    void updateParentKeySucceedsAfterChildIsRepointed() {
        database.executeQuery("UPDATE U_CHILD SET parent_id = 2 WHERE id = 1", null);
        database.executeQuery("UPDATE U_PARENT SET id = 10 WHERE id = 1", null);
        List<Map<String, Object>> rows = select("SELECT id FROM U_PARENT");
        assertEquals(2, rows.size());
        assertEquals(10L, idOf(rows, 10L));
    }

    private static long idOf(List<Map<String, Object>> rows, long expected) {
        return rows.stream().mapToLong(FkUpdateParentTest::id)
                .filter(value -> value == expected).findFirst().orElse(-1L);
    }

    private static long id(Map<String, Object> row) {
        return ((Number) row.get("id")).longValue();
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> select(String sql) {
        return (List<Map<String, Object>>) database.executeQuery(sql, null);
    }
}
