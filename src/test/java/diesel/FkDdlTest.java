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

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("query")
class FkDdlTest {
    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE D_PARENT (id LONG PRIMARY KEY, code LONG)", null);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void alterTableAddForeignKeyIsEnforced() {
        database.executeQuery("CREATE TABLE D_CHILD (id LONG PRIMARY KEY, parent_id LONG)", null);
        database.executeQuery("INSERT INTO D_PARENT (id, code) VALUES (1, 1)", null);
        database.executeQuery("ALTER TABLE D_CHILD ADD CONSTRAINT fk_d_child FOREIGN KEY (parent_id) "
                + "REFERENCES D_PARENT(id)", null);

        assertThrows(ForeignKeyViolationException.class,
                () -> database.executeQuery("INSERT INTO D_CHILD (id, parent_id) VALUES (1, 99)", null));
        database.executeQuery("INSERT INTO D_CHILD (id, parent_id) VALUES (2, 1)", null);
    }

    @Test
    void alterTableAddForeignKeyRejectsExistingOrphans() {
        database.executeQuery("CREATE TABLE D_ORPHAN (id LONG PRIMARY KEY, parent_id LONG)", null);
        database.executeQuery("INSERT INTO D_ORPHAN (id, parent_id) VALUES (1, 77)", null);
        assertThrows(ForeignKeyViolationException.class,
                () -> database.executeQuery("ALTER TABLE D_ORPHAN ADD FOREIGN KEY (parent_id) "
                        + "REFERENCES D_PARENT(id)", null));
    }

    @Test
    void cascadeAndSetNullAreAccepted() {
        database.executeQuery("CREATE TABLE D_CASCADE (id LONG PRIMARY KEY, parent_id LONG, "
                + "FOREIGN KEY (parent_id) REFERENCES D_PARENT(id) ON DELETE CASCADE ON UPDATE CASCADE)", null);
        database.executeQuery("CREATE TABLE D_SETNULL (id LONG PRIMARY KEY, parent_id LONG, "
                + "FOREIGN KEY (parent_id) REFERENCES D_PARENT(id) ON DELETE SET NULL)", null);
        database.executeQuery("INSERT INTO D_PARENT (id, code) VALUES (1, 1)", null);
        database.executeQuery("INSERT INTO D_CASCADE (id, parent_id) VALUES (1, 1)", null);
        database.executeQuery("INSERT INTO D_SETNULL (id, parent_id) VALUES (1, 1)", null);
        database.executeQuery("DELETE FROM D_PARENT WHERE id = 1", null);
        assertTrue(select("SELECT id FROM D_CASCADE").isEmpty());
        assertNull(select("SELECT parent_id FROM D_SETNULL WHERE id = 1").get(0).get("parent_id"));
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> select(String sql) {
        return (List<Map<String, Object>>) database.executeQuery(sql, null);
    }

    @Test
    void notValidSkipsExistingOrphans() {
        database.executeQuery("CREATE TABLE D_NOTVALID (id LONG PRIMARY KEY, parent_id LONG)", null);
        database.executeQuery("INSERT INTO D_NOTVALID (id, parent_id) VALUES (1, 77)", null);
        database.executeQuery("ALTER TABLE D_NOTVALID ADD CONSTRAINT fk_d_notvalid FOREIGN KEY (parent_id) "
                + "REFERENCES D_PARENT(id) NOT VALID", null);
        assertFalse(database.getCatalog().getTableSchema("D_NOTVALID").getForeignKeys().get(0).isValidated());
        database.executeQuery("INSERT INTO D_NOTVALID (id, parent_id) VALUES (2, 78)", null);
    }

    @Test
    void referencedColumnMustBeUnique() {
        assertThrows(IllegalArgumentException.class,
                () -> database.executeQuery("CREATE TABLE D_BAD (id LONG PRIMARY KEY, parent_code LONG, "
                        + "FOREIGN KEY (parent_code) REFERENCES D_PARENT(code))", null));
    }

    @Test
    void showCreateTableIncludesForeignKey() {
        database.executeQuery("CREATE TABLE D_SHOW (id LONG PRIMARY KEY, parent_id LONG, "
                + "CONSTRAINT fk_d_show FOREIGN KEY (parent_id) REFERENCES D_PARENT(id))", null);
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows = (List<Map<String, Object>>) database.executeQuery(
                "SHOW CREATE TABLE D_SHOW", null);
        String ddl = String.valueOf(rows.get(0).get("create_table"));
        assertTrue(ddl.contains("CONSTRAINT FK_D_SHOW FOREIGN KEY (PARENT_ID) REFERENCES D_PARENT(ID)"), ddl);
    }
}
