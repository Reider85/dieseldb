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
class ValidateTest {
    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE V_PARENT (id LONG PRIMARY KEY)", null);
        database.executeQuery("CREATE TABLE V_CHILD (id LONG PRIMARY KEY, parent_id LONG)", null);
        database.executeQuery("INSERT INTO V_PARENT (id) VALUES (1)", null);
        database.executeQuery("INSERT INTO V_CHILD (id, parent_id) VALUES (1, 1), (2, 1)", null);
        database.executeQuery("ALTER TABLE V_CHILD ADD CONSTRAINT fk_v_child "
                + "FOREIGN KEY (parent_id) REFERENCES V_PARENT(id) NOT VALID", null);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void validationSucceedsOnConsistentData() {
        database.executeQuery("ALTER TABLE V_CHILD VALIDATE CONSTRAINT fk_v_child", null);

        await().atMost(10, SECONDS).until(() -> "COMPLETED".equals(status("FK_V_CHILD").get("STATE")));
        assertTrue(catalogValidated());
        assertFalse(showCreate().contains("NOT VALID"), showCreate());
        assertThrows(ForeignKeyViolationException.class,
                () -> database.executeQuery("INSERT INTO V_CHILD (id, parent_id) VALUES (3, 99)", null));
    }

    @Test
    void standaloneValidationFindsConstraintByName() {
        database.executeQuery("VALIDATE CONSTRAINT fk_v_child", null);

        await().atMost(10, SECONDS).until(() -> "COMPLETED".equals(status("FK_V_CHILD").get("STATE")));
        assertTrue(catalogValidated());
        assertEquals("VALIDATE CONSTRAINT", status("FK_V_CHILD").get("OPERATION"));
    }

    @Test
    void validationFailsOnInconsistentData() {
        database.executeQuery("INSERT INTO V_CHILD (id, parent_id) VALUES (3, 99)", null);
        database.executeQuery("VALIDATE CONSTRAINT fk_v_child", null);

        await().atMost(10, SECONDS).until(() -> "FAILED".equals(status("FK_V_CHILD").get("STATE")));
        assertTrue(String.valueOf(status("FK_V_CHILD").get("MESSAGE")).contains("99"),
                String.valueOf(status("FK_V_CHILD").get("MESSAGE")));
        assertFalse(catalogValidated());
        assertTrue(showCreate().contains("NOT VALID"), showCreate());
    }

    private Map<String, Object> status(String constraintName) {
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows = (List<Map<String, Object>>) database.executeQuery("ALTER STATUS", null);
        return rows.stream()
                .filter(row -> "VALIDATE CONSTRAINT".equals(row.get("OPERATION")))
                .filter(row -> constraintName.equalsIgnoreCase(String.valueOf(row.get("CONSTRAINT_NAME"))))
                .findFirst()
                .orElse(Map.of());
    }

    private boolean catalogValidated() {
        return database.getCatalog().getTableSchema("V_CHILD").getForeignKeys().get(0).isValidated();
    }

    private String showCreate() {
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows = (List<Map<String, Object>>) database.executeQuery(
                "SHOW CREATE TABLE V_CHILD", null);
        return String.valueOf(rows.get(0).get("create_table"));
    }
}
