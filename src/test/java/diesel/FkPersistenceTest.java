package diesel;

import diesel.constraint.ForeignKeyViolationException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("query")
class FkPersistenceTest {
    @TempDir
    Path tempDir;

    private Database database;

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void foreignKeySurvivesRestart() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE P_PARENT (id LONG PRIMARY KEY)", null);
        database.executeQuery("CREATE TABLE P_CHILD (id LONG PRIMARY KEY, parent_id LONG, "
                + "CONSTRAINT fk_p_child FOREIGN KEY (parent_id) REFERENCES P_PARENT(id))", null);
        database.executeQuery("INSERT INTO P_PARENT (id) VALUES (1)", null);
        database.executeQuery("INSERT INTO P_CHILD (id, parent_id) VALUES (1, 1)", null);
        database.close();
        database = null;

        database = new Database(tempDir.toString());
        assertThrows(ForeignKeyViolationException.class,
                () -> database.executeQuery("INSERT INTO P_CHILD (id, parent_id) VALUES (2, 99)", null));
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows = (List<Map<String, Object>>) database.executeQuery(
                "SHOW CREATE TABLE P_CHILD", null);
        assertTrue(String.valueOf(rows.get(0).get("create_table")).contains("FOREIGN KEY (PARENT_ID)"));
    }

    @Test
    void notValidFlagSurvivesRestart() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE P_PARENT2 (id LONG PRIMARY KEY)", null);
        database.executeQuery("CREATE TABLE P_CHILD2 (id LONG PRIMARY KEY, parent_id LONG)", null);
        database.executeQuery("INSERT INTO P_CHILD2 (id, parent_id) VALUES (1, 77)", null);
        database.executeQuery("ALTER TABLE P_CHILD2 ADD CONSTRAINT fk_p_child2 "
                + "FOREIGN KEY (parent_id) REFERENCES P_PARENT2(id) NOT VALID", null);
        database.close();
        database = null;

        database = new Database(tempDir.toString());
        assertFalse(database.getCatalog().getTableSchema("P_CHILD2").getForeignKeys().get(0).isValidated());
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows = (List<Map<String, Object>>) database.executeQuery(
                "SHOW CREATE TABLE P_CHILD2", null);
        assertTrue(String.valueOf(rows.get(0).get("create_table")).contains("NOT VALID"));
        database.executeQuery("INSERT INTO P_CHILD2 (id, parent_id) VALUES (2, 78)", null);
    }
}
