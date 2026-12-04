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
import static org.junit.jupiter.api.Assertions.assertThrows;

@Tag("query")
class AfterDeleteTriggerTest {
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

    private void execute(String sql) {
        database.executeQuery(sql, null);
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> select(String sql) {
        return (List<Map<String, Object>>) database.executeQuery(sql, null);
    }

    @Test
    void afterDeleteWritesOldRowToAuditLog() {
        execute("CREATE TABLE TRG_AUDIT (id LONG PRIMARY KEY, event STRING)");
        execute("CREATE TABLE TRG_SOURCE (id LONG PRIMARY KEY, name STRING)");
        execute("CREATE TRIGGER trg_audit AFTER DELETE ON TRG_SOURCE FOR EACH ROW "
                + "EXECUTE INSERT INTO TRG_AUDIT (id, event) VALUES (OLD.id, OLD.name)");
        execute("INSERT INTO TRG_SOURCE (id, name) VALUES (1, 'alice')");

        execute("DELETE FROM TRG_SOURCE WHERE id = 1");

        assertEquals(0, select("SELECT id FROM TRG_SOURCE").size());
        Map<String, Object> audit = select("SELECT id, event FROM TRG_AUDIT WHERE id = 1").get(0);
        assertEquals(1L, audit.get("id"));
        assertEquals("alice", audit.get("event"));
    }

    @Test
    void oldStringValuesAreEscapedInTriggerBody() {
        execute("CREATE TABLE TRG_AUDIT2 (id LONG PRIMARY KEY, event STRING)");
        execute("CREATE TABLE TRG_SOURCE2 (id LONG PRIMARY KEY, name STRING)");
        execute("CREATE TRIGGER trg_escape AFTER DELETE ON TRG_SOURCE2 FOR EACH ROW "
                + "EXECUTE INSERT INTO TRG_AUDIT2 (id, event) VALUES (OLD.id, OLD.name)");
        execute("INSERT INTO TRG_SOURCE2 (id, name) VALUES (1, 'O''Brien')");

        execute("DELETE FROM TRG_SOURCE2 WHERE id = 1");

        assertEquals("O'Brien", select("SELECT event FROM TRG_AUDIT2 WHERE id = 1").get(0).get("event"));
    }

    @Test
    void triggerSurvivesRestartWithPriority() {
        execute("CREATE TABLE TRG_AUDIT3 (id LONG PRIMARY KEY, event STRING)");
        execute("CREATE TABLE TRG_SOURCE3 (id LONG PRIMARY KEY, name STRING)");
        execute("CREATE TRIGGER trg_restart AFTER DELETE ON TRG_SOURCE3 FOR EACH ROW PRIORITY 7 "
                + "EXECUTE INSERT INTO TRG_AUDIT3 (id, event) VALUES (OLD.id, OLD.name)");
        execute("INSERT INTO TRG_SOURCE3 (id, name) VALUES (1, 'bob')");
        database.close();
        database = new Database(tempDir.toString());

        execute("DELETE FROM TRG_SOURCE3 WHERE id = 1");

        assertEquals("bob", select("SELECT event FROM TRG_AUDIT3 WHERE id = 1").get(0).get("event"));
        execute("DROP TRIGGER trg_restart");
        execute("INSERT INTO TRG_SOURCE3 (id, name) VALUES (2, 'carol')");
        execute("DELETE FROM TRG_SOURCE3 WHERE id = 2");
        assertEquals(1, select("SELECT id FROM TRG_AUDIT3").size());
    }

    @Test
    void failingAfterBodyPropagatesButRowIsAlreadyDeleted() {
        execute("CREATE TABLE TRG_AUDIT4 (id LONG PRIMARY KEY, event STRING)");
        execute("CREATE TABLE TRG_SOURCE4 (id LONG PRIMARY KEY, name STRING)");
        execute("CREATE TRIGGER trg_fail AFTER DELETE ON TRG_SOURCE4 FOR EACH ROW "
                + "EXECUTE INSERT INTO TRG_AUDIT4 (id, event) VALUES (1, 'failed')");
        execute("INSERT INTO TRG_SOURCE4 (id, name) VALUES (1, 'dave')");
        execute("INSERT INTO TRG_SOURCE4 (id, name) VALUES (2, 'erin')");

        assertThrows(IllegalStateException.class, () -> execute("DELETE FROM TRG_SOURCE4"));

        assertEquals(0, select("SELECT id FROM TRG_SOURCE4").size());
        assertEquals(1, select("SELECT id FROM TRG_AUDIT4").size());
    }
}
