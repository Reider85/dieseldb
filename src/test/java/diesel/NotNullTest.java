package diesel;

import diesel.constraint.NotNullViolationException;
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
class NotNullTest {
    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void insertWithoutValueFails() {
        database.executeQuery("CREATE TABLE NN1 (id LONG PRIMARY KEY, name STRING NOT NULL)", null);
        assertThrows(NotNullViolationException.class,
                () -> database.executeQuery("INSERT INTO NN1 (id) VALUES (1)", null));
        assertTrue(select("SELECT id FROM NN1").isEmpty());
    }

    @Test
    void explicitNullFails() {
        database.executeQuery("CREATE TABLE NN2 (id LONG PRIMARY KEY, name STRING NOT NULL)", null);
        assertThrows(NotNullViolationException.class,
                () -> database.executeQuery("INSERT INTO NN2 (id, name) VALUES (1, NULL)", null));
        assertTrue(select("SELECT id FROM NN2").isEmpty());
    }

    @Test
    void validInsertSucceeds() {
        database.executeQuery("CREATE TABLE NN3 (id LONG PRIMARY KEY, name STRING NOT NULL)", null);
        database.executeQuery("INSERT INTO NN3 (id, name) VALUES (1, 'alice')", null);
        assertEquals("alice", select("SELECT name FROM NN3").get(0).get("name"));
    }

    @Test
    void defaultSatisfiesNotNull() {
        database.executeQuery("CREATE TABLE NN4 (id LONG PRIMARY KEY, status STRING NOT NULL DEFAULT 'new')", null);
        database.executeQuery("INSERT INTO NN4 (id) VALUES (1)", null);
        assertEquals("new", select("SELECT status FROM NN4").get(0).get("status"));
    }

    @Test
    void multiRowViolationKeepsEarlierRows() {
        database.executeQuery("CREATE TABLE NN5 (id LONG PRIMARY KEY, name STRING NOT NULL)", null);
        assertThrows(NotNullViolationException.class,
                () -> database.executeQuery("INSERT INTO NN5 (id, name) VALUES (1, 'a'), (2, NULL)", null));
        assertEquals(1, select("SELECT id FROM NN5").size());
    }

    @Test
    void notNullSurvivesRestart() {
        database.executeQuery("CREATE TABLE NN6 (id LONG PRIMARY KEY, name STRING NOT NULL)", null);
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> ddl = (List<Map<String, Object>>) database.executeQuery(
                "SHOW CREATE TABLE NN6", null);
        assertTrue(String.valueOf(ddl.get(0).get("create_table")).contains("NOT NULL"), ddl.toString());
        database.close();

        database = new Database(tempDir.toString());
        assertThrows(NotNullViolationException.class,
                () -> database.executeQuery("INSERT INTO NN6 (id) VALUES (1)", null));
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> select(String sql) {
        return (List<Map<String, Object>>) database.executeQuery(sql, null);
    }
}
