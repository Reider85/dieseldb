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

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static java.util.concurrent.TimeUnit.SECONDS;

@Tag("query")
class InvalidConstraintTest {
    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE I_PARENT (id LONG PRIMARY KEY)", null);
        database.executeQuery("CREATE TABLE I_CHILD (id LONG PRIMARY KEY, parent_id LONG)", null);
        database.executeQuery("INSERT INTO I_PARENT (id) VALUES (1)", null);
        database.executeQuery("INSERT INTO I_CHILD (id, parent_id) VALUES (1, 99)", null);
        database.executeQuery("ALTER TABLE I_CHILD ADD CONSTRAINT fk_i_child "
                + "FOREIGN KEY (parent_id) REFERENCES I_PARENT(id) NOT VALID", null);
        database.executeQuery("VALIDATE CONSTRAINT fk_i_child", null);
        await().atMost(10, SECONDS).until(() -> "FAILED".equals(status().get("STATE")));
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void invalidConstraintDoesNotBlockDml() {
        assertFalse(catalogValidated());
        assertTrue(showCreate().contains("NOT VALID"), showCreate());

        database.executeQuery("INSERT INTO I_CHILD (id, parent_id) VALUES (2, 1)", null);
        database.executeQuery("UPDATE I_CHILD SET parent_id = 1 WHERE id = 1", null);
        database.executeQuery("DELETE FROM I_CHILD WHERE id = 2", null);
        assertEquals(1, select("SELECT * FROM I_CHILD").size());
    }

    @Test
    void failedConstraintCanBeDroppedAndReadded() {
        assertThrows(ForeignKeyViolationException.class,
                () -> database.executeQuery("ALTER TABLE I_CHILD ADD CONSTRAINT fk_i_second "
                        + "FOREIGN KEY (parent_id) REFERENCES I_PARENT(id)", null));

        database.executeQuery("ALTER TABLE I_CHILD DROP CONSTRAINT fk_i_child", null);
        assertTrue(database.getCatalog().getTableSchema("I_CHILD").getForeignKeys().isEmpty());
        assertFalse(showCreate().contains("NOT VALID"), showCreate());
        assertThrows(IllegalArgumentException.class,
                () -> database.executeQuery("ALTER TABLE I_CHILD DROP CONSTRAINT fk_i_child", null));

        database.executeQuery("UPDATE I_CHILD SET parent_id = 1 WHERE id = 1", null);
        database.executeQuery("ALTER TABLE I_CHILD ADD CONSTRAINT fk_i_child "
                + "FOREIGN KEY (parent_id) REFERENCES I_PARENT(id)", null);
        assertTrue(catalogValidated());
        assertThrows(ForeignKeyViolationException.class,
                () -> database.executeQuery("INSERT INTO I_CHILD (id, parent_id) VALUES (3, 99)", null));
    }

    private Map<String, Object> status() {
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows = (List<Map<String, Object>>) database.executeQuery("ALTER STATUS", null);
        return rows.stream()
                .filter(row -> "VALIDATE CONSTRAINT".equals(row.get("OPERATION")))
                .findFirst()
                .orElse(Map.of());
    }

    private boolean catalogValidated() {
        return database.getCatalog().getTableSchema("I_CHILD").getForeignKeys().get(0).isValidated();
    }

    private String showCreate() {
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows = (List<Map<String, Object>>) database.executeQuery(
                "SHOW CREATE TABLE I_CHILD", null);
        return String.valueOf(rows.get(0).get("create_table"));
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> select(String sql) {
        return (List<Map<String, Object>>) database.executeQuery(sql, null);
    }
}
