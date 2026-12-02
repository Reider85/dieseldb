package diesel;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("query")
@Isolated
class OnlineAddConstraintTest {
    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE OA_PARENT (id LONG PRIMARY KEY)", null);
        database.executeQuery("CREATE TABLE OA_CHILD (id LONG PRIMARY KEY, parent_id LONG)", null);
        StringBuilder parents = new StringBuilder("INSERT INTO OA_PARENT (id) VALUES ");
        for (int i = 1; i <= 100; i++) {
            if (i > 1) {
                parents.append(", ");
            }
            parents.append('(').append(i).append(')');
        }
        database.executeQuery(parents.toString(), null);
        for (int chunk = 0; chunk < 40; chunk++) {
            StringBuilder sql = new StringBuilder("INSERT INTO OA_CHILD (id, parent_id) VALUES ");
            for (int i = 0; i < 500; i++) {
                int id = chunk * 500 + i + 1;
                if (i > 0) {
                    sql.append(", ");
                }
                sql.append('(').append(id).append(", ").append(id % 100 + 1).append(')');
            }
            database.executeQuery(sql.toString(), null);
        }
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void addNotValidIsMetadataOnlyAndFast() {
        long startNanos = System.nanoTime();
        database.executeQuery("ALTER TABLE OA_CHILD ADD CONSTRAINT fk_oa_child "
                + "FOREIGN KEY (parent_id) REFERENCES OA_PARENT(id) NOT VALID", null);
        long elapsedMs = (System.nanoTime() - startNanos) / 1_000_000L;

        assertTrue(elapsedMs < 100, "ADD CONSTRAINT NOT VALID took " + elapsedMs + " ms");
        assertFalse(catalogValidated(), "NOT VALID constraint must be marked invalid in the catalog");
        assertTrue(showCreate().contains("NOT VALID"), showCreate());

        database.executeQuery("INSERT INTO OA_CHILD (id, parent_id) VALUES (20001, 999999)", null);
        assertEquals(1, select("SELECT * FROM OA_CHILD WHERE parent_id = 999999").size());
    }

    private boolean catalogValidated() {
        return database.getCatalog().getTableSchema("OA_CHILD").getForeignKeys().get(0).isValidated();
    }

    private String showCreate() {
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows = (List<Map<String, Object>>) database.executeQuery(
                "SHOW CREATE TABLE OA_CHILD", null);
        return String.valueOf(rows.get(0).get("create_table"));
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> select(String sql) {
        return (List<Map<String, Object>>) database.executeQuery(sql, null);
    }
}
