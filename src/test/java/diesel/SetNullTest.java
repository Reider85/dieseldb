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
import static org.junit.jupiter.api.Assertions.assertNull;

@Tag("query")
class SetNullTest {
    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE SN_P (id LONG PRIMARY KEY)", null);
        database.executeQuery("CREATE TABLE SN_C (id LONG PRIMARY KEY, parent_id LONG, "
                + "FOREIGN KEY (parent_id) REFERENCES SN_P(id) ON DELETE SET NULL)", null);
        database.executeQuery("INSERT INTO SN_P (id) VALUES (1), (2)", null);
        database.executeQuery("INSERT INTO SN_C (id, parent_id) VALUES (1, 1), (2, 2)", null);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void deleteParentSetsChildForeignKeyToNull() {
        database.executeQuery("DELETE FROM SN_P WHERE id = 1", null);
        List<Map<String, Object>> children = select("SELECT id, parent_id FROM SN_C WHERE id = 1");
        assertEquals(1, children.size());
        assertNull(children.get(0).get("parent_id"));
        assertEquals(1, select("SELECT id FROM SN_P").size());
    }

    @Test
    void otherChildrenKeepTheirForeignKey() {
        database.executeQuery("DELETE FROM SN_P WHERE id = 1", null);
        List<Map<String, Object>> children = select("SELECT parent_id FROM SN_C WHERE id = 2");
        assertEquals(2L, ((Number) children.get(0).get("parent_id")).longValue());
    }

    @Test
    void nullForeignKeyNeverBlocksParentDelete() {
        database.executeQuery("INSERT INTO SN_C (id, parent_id) VALUES (3, NULL)", null);
        database.executeQuery("DELETE FROM SN_P WHERE id = 2", null);
        assertEquals(1, select("SELECT id FROM SN_P").size());
        assertEquals(3, select("SELECT id FROM SN_C").size());
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> select(String sql) {
        return (List<Map<String, Object>>) database.executeQuery(sql, null);
    }
}
