package diesel;

import diesel.constraint.NotNullViolationException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("query")
class NamedColumnConstraintTest {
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
    void explicitNamesAreEnforcedRenderedAndDroppable() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE NCC1 (id LONG PRIMARY KEY, "
                + "name STRING CONSTRAINT nn_ncc1_name NOT NULL, "
                + "score LONG CONSTRAINT df_ncc1_score DEFAULT 7)", null);
        assertThrows(NotNullViolationException.class,
                () -> database.executeQuery("INSERT INTO NCC1 (id) VALUES (1)", null));
        database.executeQuery("INSERT INTO NCC1 (id, name) VALUES (2, 'alice')", null);
        assertEquals(7L, ((Number) select("SELECT score FROM NCC1").get(0).get("score")).longValue());

        String ddl = String.valueOf(showCreate("NCC1")).toUpperCase(Locale.ROOT);
        assertTrue(ddl.contains("CONSTRAINT NN_NCC1_NAME NOT NULL"), ddl);
        assertTrue(ddl.contains("CONSTRAINT DF_NCC1_SCORE DEFAULT 7"), ddl);

        database.executeQuery("ALTER TABLE NCC1 DROP CONSTRAINT nn_ncc1_name", null);
        database.executeQuery("INSERT INTO NCC1 (id, name) VALUES (3, NULL)", null);
        database.executeQuery("ALTER TABLE NCC1 DROP CONSTRAINT df_ncc1_score", null);
        database.executeQuery("INSERT INTO NCC1 (id, name, score) VALUES (4, 'bob', NULL)", null);
        assertTrue(select("SELECT score FROM NCC1").stream()
                .anyMatch(row -> row.get("score") == null));
    }

    @Test
    void implicitNamesAreDroppable() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE NCC2 (id LONG PRIMARY KEY, "
                + "name STRING NOT NULL, score LONG DEFAULT 9)", null);
        database.executeQuery("ALTER TABLE NCC2 DROP CONSTRAINT NN_NCC2_NAME", null);
        database.executeQuery("INSERT INTO NCC2 (id, name) VALUES (1, NULL)", null);
        database.executeQuery("ALTER TABLE NCC2 DROP CONSTRAINT DF_NCC2_SCORE", null);
        database.executeQuery("INSERT INTO NCC2 (id, name, score) VALUES (2, 'a', NULL)", null);
        assertTrue(select("SELECT score FROM NCC2").stream()
                .anyMatch(row -> row.get("score") == null));
    }

    @Test
    void namedColumnConstraintsWorkInPartitionedTables() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE NCC3 (id LONG PRIMARY KEY, region STRING, "
                + "name STRING CONSTRAINT nn_ncc3_name NOT NULL) PARTITION BY LIST (region)", null);
        assertThrows(NotNullViolationException.class,
                () -> database.executeQuery(
                        "INSERT INTO NCC3 (id, region, name) VALUES (1, 'a', NULL)", null));
        database.executeQuery("ALTER TABLE NCC3 DROP CONSTRAINT nn_ncc3_name", null);
        database.executeQuery("INSERT INTO NCC3 (id, region, name) VALUES (2, 'a', NULL)", null);
        assertEquals(1, select("SELECT id FROM NCC3").size());
    }

    @Test
    void namesSurviveRestart() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE NCC4 (id LONG PRIMARY KEY, "
                + "name STRING CONSTRAINT nn_ncc4 NOT NULL)", null);
        database.close();
        database = null;

        database = new Database(tempDir.toString());
        database.executeQuery("ALTER TABLE NCC4 DROP CONSTRAINT nn_ncc4", null);
        database.executeQuery("INSERT INTO NCC4 (id, name) VALUES (1, NULL)", null);
        assertEquals(1, select("SELECT id FROM NCC4").size());
        assertThrows(IllegalArgumentException.class,
                () -> database.executeQuery("ALTER TABLE NCC4 DROP CONSTRAINT nn_ncc4", null));
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> showCreate(String table) {
        return (List<Map<String, Object>>) database.executeQuery("SHOW CREATE TABLE " + table, null);
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> select(String sql) {
        return (List<Map<String, Object>>) database.executeQuery(sql, null);
    }
}
