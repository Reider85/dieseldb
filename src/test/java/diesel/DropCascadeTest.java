package diesel;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("query")
class DropCascadeTest {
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
    void cascadeRemovesDependentForeignKeysAndUniqueKey() {
        setup();
        database.executeQuery("ALTER TABLE DEP_P DROP CONSTRAINT uq_dep_code CASCADE", null);

        assertTrue(database.getTable("DEP_P").getNamedUniqueConstraints().isEmpty());
        assertTrue(database.getTable("DEP_C").getForeignKeys().isEmpty());
        assertTrue(database.getCatalog().getTableSchema("DEP_C").getForeignKeys().isEmpty());

        database.executeQuery("INSERT INTO DEP_C (id, parent_code) VALUES (5, 999)", null);
        assertEquals(1, select("SELECT id FROM DEP_C").size());
    }

    @Test
    void cascadeSurvivesRestart() {
        setup();
        database.executeQuery("ALTER TABLE DEP_P DROP CONSTRAINT uq_dep_code CASCADE", null);
        database.close();
        database = null;

        database = new Database(tempDir.toString());
        assertTrue(database.getTable("DEP_C").getForeignKeys().isEmpty());
        database.executeQuery("INSERT INTO DEP_C (id, parent_code) VALUES (6, 999)", null);
        assertEquals(1, select("SELECT id FROM DEP_C").size());
    }

    @Test
    void cascadeWithoutDependentsDropsPlainConstraint() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE DC_CASCADE (id LONG PRIMARY KEY, "
                + "CONSTRAINT ck_cascade CHECK (id > 0))", null);
        database.executeQuery("ALTER TABLE DC_CASCADE DROP CONSTRAINT ck_cascade CASCADE", null);
        assertTrue(database.getCatalog().getTableSchema("DC_CASCADE").getCheckConstraints().isEmpty());
    }

    private void setup() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE DEP_P (id LONG PRIMARY KEY, code LONG)", null);
        database.executeQuery("CREATE UNIQUE INDEX uq_dep_code ON DEP_P (code)", null);
        database.executeQuery("CREATE TABLE DEP_C (id LONG PRIMARY KEY, parent_code LONG, "
                + "CONSTRAINT fk_dep_child FOREIGN KEY (parent_code) REFERENCES DEP_P(code))", null);
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> select(String sql) {
        return (List<Map<String, Object>>) database.executeQuery(sql, null);
    }
}
