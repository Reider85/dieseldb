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
class FkBasicTest {
    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE FK_PARENT (id LONG PRIMARY KEY, name STRING)", null);
        database.executeQuery("CREATE TABLE FK_CHILD (id LONG PRIMARY KEY, parent_id LONG, name STRING, "
                + "FOREIGN KEY (parent_id) REFERENCES FK_PARENT(id))", null);
        database.executeQuery("INSERT INTO FK_PARENT (id, name) VALUES (1, 'p1'), (2, 'p2')", null);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void insertWithExistingParentSucceeds() {
        database.executeQuery("INSERT INTO FK_CHILD (id, parent_id, name) VALUES (1, 1, 'c1')", null);
        assertEquals(1, select("SELECT id FROM FK_CHILD").size());
    }

    @Test
    void insertWithMissingParentThrows() {
        ForeignKeyViolationException exception = assertThrows(ForeignKeyViolationException.class,
                () -> database.executeQuery(
                        "INSERT INTO FK_CHILD (id, parent_id, name) VALUES (1, 99, 'c1')", null));
        org.junit.jupiter.api.Assertions.assertTrue(exception.getMessage().contains("FK_PARENT"));
    }

    @Test
    void insertWithNullForeignKeySucceeds() {
        database.executeQuery("INSERT INTO FK_CHILD (id, parent_id, name) VALUES (1, NULL, 'c1')", null);
        assertEquals(1, select("SELECT id FROM FK_CHILD WHERE parent_id IS NULL").size());
    }

    @Test
    void multiRowInsertWithOneMissingParentThrows() {
        assertThrows(ForeignKeyViolationException.class,
                () -> database.executeQuery("INSERT INTO FK_CHILD (id, parent_id, name) "
                        + "VALUES (1, 1, 'ok'), (2, 77, 'bad')", null));
    }

    @Test
    void updateChildForeignKeyToMissingParentThrows() {
        database.executeQuery("INSERT INTO FK_CHILD (id, parent_id, name) VALUES (1, 1, 'c1')", null);
        assertThrows(ForeignKeyViolationException.class,
                () -> database.executeQuery("UPDATE FK_CHILD SET parent_id = 88 WHERE id = 1", null));
        assertEquals(1L, ((Number) select("SELECT parent_id FROM FK_CHILD").get(0).get("parent_id")).longValue());
    }

    @Test
    void updateChildForeignKeyToExistingParentSucceeds() {
        database.executeQuery("INSERT INTO FK_CHILD (id, parent_id, name) VALUES (1, 1, 'c1')", null);
        database.executeQuery("UPDATE FK_CHILD SET parent_id = 2 WHERE id = 1", null);
        assertEquals(2L, ((Number) select("SELECT parent_id FROM FK_CHILD").get(0).get("parent_id")).longValue());
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> select(String sql) {
        return (List<Map<String, Object>>) database.executeQuery(sql, null);
    }
}
