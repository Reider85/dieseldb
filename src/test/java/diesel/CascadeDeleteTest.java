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
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("query")
class CascadeDeleteTest {
    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE CD_P (id LONG PRIMARY KEY, name STRING)", null);
        database.executeQuery("CREATE TABLE CD_C (id LONG PRIMARY KEY, parent_id LONG, "
                + "FOREIGN KEY (parent_id) REFERENCES CD_P(id) ON DELETE CASCADE)", null);
        database.executeQuery("CREATE TABLE CD_G (id LONG PRIMARY KEY, child_id LONG, "
                + "FOREIGN KEY (child_id) REFERENCES CD_C(id) ON DELETE CASCADE)", null);
        database.executeQuery("INSERT INTO CD_P (id, name) VALUES (1, 'p1'), (2, 'p2')", null);
        database.executeQuery("INSERT INTO CD_C (id, parent_id) VALUES (1, 1), (2, 2)", null);
        database.executeQuery("INSERT INTO CD_G (id, child_id) VALUES (1, 1), (2, 2)", null);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void deleteParentCascadesToChildAndGrandchild() {
        database.executeQuery("DELETE FROM CD_P WHERE id = 1", null);
        assertEquals(1, select("SELECT id FROM CD_P").size());
        assertEquals(1, select("SELECT id FROM CD_C").size());
        assertEquals(1, select("SELECT id FROM CD_G").size());
        assertEquals(2L, id(select("SELECT id FROM CD_C").get(0)));
        assertEquals(2L, id(select("SELECT id FROM CD_G").get(0)));
    }

    @Test
    void deleteParentWithoutChildrenSucceeds() {
        database.executeQuery("INSERT INTO CD_P (id, name) VALUES (3, 'p3')", null);
        database.executeQuery("DELETE FROM CD_P WHERE id = 3", null);
        assertEquals(2, select("SELECT id FROM CD_P").size());
        assertEquals(2, select("SELECT id FROM CD_C").size());
    }

    @Test
    void cascadeIsCaseInsensitive() {
        database.executeQuery("CREATE TABLE CD_CI_P (id LONG PRIMARY KEY)", null);
        database.executeQuery("CREATE TABLE CD_CI_C (id LONG PRIMARY KEY, parent_id LONG, "
                + "foreign key (parent_id) references CD_CI_P(id) on delete cascade)", null);
        database.executeQuery("INSERT INTO CD_CI_P (id) VALUES (1)", null);
        database.executeQuery("INSERT INTO CD_CI_C (id, parent_id) VALUES (1, 1)", null);
        database.executeQuery("DELETE FROM CD_CI_P WHERE id = 1", null);
        assertTrue(select("SELECT id FROM CD_CI_C").isEmpty());
    }

    @Test
    void restrictStillBlocksWhenAnotherFkCascades() {
        database.executeQuery("CREATE TABLE CD_R (id LONG PRIMARY KEY, parent_id LONG, "
                + "FOREIGN KEY (parent_id) REFERENCES CD_P(id) ON DELETE RESTRICT)", null);
        database.executeQuery("INSERT INTO CD_R (id, parent_id) VALUES (1, 1)", null);
        assertThrows(ForeignKeyViolationException.class,
                () -> database.executeQuery("DELETE FROM CD_P WHERE id = 1", null));
        assertEquals(2, select("SELECT id FROM CD_P").size());
        assertEquals(2, select("SELECT id FROM CD_C").size());
        assertEquals(1, select("SELECT id FROM CD_R").size());
    }

    private static long id(Map<String, Object> row) {
        return ((Number) row.get("id")).longValue();
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> select(String sql) {
        return (List<Map<String, Object>>) database.executeQuery(sql, null);
    }
}
