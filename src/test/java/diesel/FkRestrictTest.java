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
class FkRestrictTest {
    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE R_PARENT (id LONG PRIMARY KEY, name STRING)", null);
        database.executeQuery("CREATE TABLE R_CHILD (id LONG PRIMARY KEY, parent_id LONG, "
                + "FOREIGN KEY (parent_id) REFERENCES R_PARENT(id) ON DELETE RESTRICT)", null);
        database.executeQuery("INSERT INTO R_PARENT (id, name) VALUES (1, 'p1'), (2, 'p2'), (3, 'p3')", null);
        database.executeQuery("INSERT INTO R_CHILD (id, parent_id) VALUES (1, 1), (2, 2)", null);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void deleteParentWithChildrenThrows() {
        assertThrows(ForeignKeyViolationException.class,
                () -> database.executeQuery("DELETE FROM R_PARENT WHERE id = 1", null));
        assertEquals(3, select("SELECT id FROM R_PARENT").size());
    }

    @Test
    void deleteParentWithoutChildrenSucceeds() {
        database.executeQuery("DELETE FROM R_PARENT WHERE id = 3", null);
        assertEquals(2, select("SELECT id FROM R_PARENT").size());
    }

    @Test
    void nullForeignKeyDoesNotBlockParentDelete() {
        database.executeQuery("DELETE FROM R_CHILD WHERE parent_id = 2", null);
        database.executeQuery("INSERT INTO R_CHILD (id, parent_id) VALUES (3, NULL)", null);
        database.executeQuery("DELETE FROM R_PARENT WHERE id = 2", null);
        assertEquals(2, select("SELECT id FROM R_PARENT").size());
    }

    @Test
    void parentDeleteSucceedsAfterChildrenAreRemoved() {
        database.executeQuery("DELETE FROM R_CHILD WHERE parent_id = 1", null);
        database.executeQuery("DELETE FROM R_PARENT WHERE id = 1", null);
        assertEquals(2, select("SELECT id FROM R_PARENT").size());
    }

    @Test
    void explicitNoActionAlsoRejectsParentDelete() {
        database.executeQuery("CREATE TABLE N_PARENT (id LONG PRIMARY KEY)", null);
        database.executeQuery("CREATE TABLE N_CHILD (id LONG PRIMARY KEY, parent_id LONG, "
                + "FOREIGN KEY (parent_id) REFERENCES N_PARENT(id) ON DELETE NO ACTION)", null);
        database.executeQuery("INSERT INTO N_PARENT (id) VALUES (1)", null);
        database.executeQuery("INSERT INTO N_CHILD (id, parent_id) VALUES (1, 1)", null);
        assertThrows(ForeignKeyViolationException.class,
                () -> database.executeQuery("DELETE FROM N_PARENT WHERE id = 1", null));
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> select(String sql) {
        return (List<Map<String, Object>>) database.executeQuery(sql, null);
    }
}
