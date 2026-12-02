package diesel;

import diesel.constraint.CheckViolationException;
import org.junit.jupiter.api.AfterEach;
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
class NamedConstraintTest {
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
    void namedCheckInCreateTableIsShownAndEnforced() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE N_CREATE (id LONG PRIMARY KEY, age LONG, "
                + "CONSTRAINT ck_age CHECK (age > 0))", null);
        database.executeQuery("INSERT INTO N_CREATE (id, age) VALUES (1, 1)", null);
        assertThrows(CheckViolationException.class,
                () -> database.executeQuery("INSERT INTO N_CREATE (id, age) VALUES (2, 0)", null));
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows = (List<Map<String, Object>>) database.executeQuery(
                "SHOW CREATE TABLE N_CREATE", null);
        assertTrue(String.valueOf(rows.get(0).get("create_table"))
                .toUpperCase(java.util.Locale.ROOT).contains("CONSTRAINT CK_AGE CHECK (AGE > 0)"));
    }

    @Test
    void alterAddNamedCheckIsEnforced() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE N_ALTER (id LONG PRIMARY KEY, age LONG)", null);
        database.executeQuery("ALTER TABLE N_ALTER ADD CONSTRAINT ck_alter CHECK (age > 0)", null);
        database.executeQuery("INSERT INTO N_ALTER (id, age) VALUES (1, 1)", null);
        assertThrows(CheckViolationException.class,
                () -> database.executeQuery("INSERT INTO N_ALTER (id, age) VALUES (2, 0)", null));
        assertEquals(1, database.getCatalog().getTableSchema("N_ALTER").getCheckConstraints().size());
    }

    @Test
    void dropConstraintRemovesOnlyTheNamedCheck() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE N_DROP (id LONG PRIMARY KEY, age LONG, "
                + "CONSTRAINT ck_low CHECK (age > 0), CONSTRAINT ck_high CHECK (age < 100))", null);
        database.executeQuery("ALTER TABLE N_DROP DROP CONSTRAINT ck_low", null);

        List<diesel.storage.page.CatalogSchema.CheckConstraintSchema> remaining =
                database.getCatalog().getTableSchema("N_DROP").getCheckConstraints();
        assertEquals(1, remaining.size());
        assertEquals("CK_HIGH", remaining.get(0).getName());

        database.executeQuery("INSERT INTO N_DROP (id, age) VALUES (1, -5)", null);
        assertThrows(CheckViolationException.class,
                () -> database.executeQuery("INSERT INTO N_DROP (id, age) VALUES (2, 200)", null));
    }

    @Test
    void dropUnknownConstraintFails() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE N_UNKNOWN (id LONG PRIMARY KEY, "
                + "CONSTRAINT ck_unknown CHECK (id > 0))", null);
        assertThrows(IllegalArgumentException.class,
                () -> database.executeQuery("ALTER TABLE N_UNKNOWN DROP CONSTRAINT no_such_check", null));
    }

    @Test
    void namedCheckSurvivesRestart() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE N_RESTART (id LONG PRIMARY KEY, age LONG, "
                + "CONSTRAINT ck_restart CHECK (age > 0))", null);
        database.executeQuery("INSERT INTO N_RESTART (id, age) VALUES (1, 5)", null);
        database.close();
        database = null;

        database = new Database(tempDir.toString());
        assertThrows(CheckViolationException.class,
                () -> database.executeQuery("INSERT INTO N_RESTART (id, age) VALUES (2, -1)", null));
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows = (List<Map<String, Object>>) database.executeQuery(
                "SHOW CREATE TABLE N_RESTART", null);
        assertTrue(String.valueOf(rows.get(0).get("create_table"))
                .toUpperCase(java.util.Locale.ROOT).contains("CONSTRAINT CK_RESTART CHECK (AGE > 0)"));
    }
}
