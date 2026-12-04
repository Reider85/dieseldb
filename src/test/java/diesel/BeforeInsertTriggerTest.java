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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

@Tag("query")
class BeforeInsertTriggerTest {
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
    void nowProjectionPopulatesCreatedAtBeforeInsert() {
        execute("CREATE TABLE TRG_EVENTS (id LONG PRIMARY KEY, name STRING, created_at STRING)");
        execute("CREATE TRIGGER trg_created BEFORE INSERT ON TRG_EVENTS FOR EACH ROW "
                + "EXECUTE SELECT NOW() AS created_at");

        execute("INSERT INTO TRG_EVENTS (id, name) VALUES (1, 'alice')");

        List<Map<String, Object>> rows = select("SELECT id, created_at FROM TRG_EVENTS WHERE id = 1");
        assertEquals(1, rows.size());
        Object createdAt = rows.get(0).get("created_at");
        assertNotNull(createdAt);
        assertFalse(createdAt.toString().isBlank());
    }

    @Test
    void newQualifiedColumnCanBeModified() {
        execute("CREATE TABLE TRG_PRICES (id LONG PRIMARY KEY, price LONG)");
        execute("CREATE TRIGGER trg_double BEFORE INSERT ON TRG_PRICES FOR EACH ROW "
                + "EXECUTE SELECT NEW.price * 2 AS price");

        execute("INSERT INTO TRG_PRICES (id, price) VALUES (1, 21)");

        assertEquals(42L, select("SELECT price FROM TRG_PRICES WHERE id = 1").get(0).get("price"));
    }

    @Test
    void multipleBeforeTriggersFireInCreationOrder() {
        execute("CREATE TABLE TRG_ORDER (id LONG PRIMARY KEY, marker LONG)");
        execute("CREATE TRIGGER trg_first BEFORE INSERT ON TRG_ORDER FOR EACH ROW "
                + "EXECUTE SELECT 1 AS marker");
        execute("CREATE TRIGGER trg_second BEFORE INSERT ON TRG_ORDER FOR EACH ROW "
                + "EXECUTE SELECT 2 AS marker");

        execute("INSERT INTO TRG_ORDER (id) VALUES (1)");

        assertEquals(2L, select("SELECT marker FROM TRG_ORDER WHERE id = 1").get(0).get("marker"));
    }

    @Test
    void failingTriggerBodyAbortsTheInsert() {
        execute("CREATE TABLE TRG_ABORT (id LONG PRIMARY KEY, marker LONG)");
        execute("CREATE TRIGGER trg_fail BEFORE INSERT ON TRG_ABORT FOR EACH ROW "
                + "EXECUTE SELECT 1 / 0 AS marker");

        assertThrows(ArithmeticException.class,
                () -> execute("INSERT INTO TRG_ABORT (id) VALUES (1)"));
        assertEquals(0, select("SELECT id FROM TRG_ABORT").size());
    }

    @Test
    void insertTriggerBodyWritesAuditRowWithoutRecursion() {
        execute("CREATE TABLE TRG_AUDIT (id LONG PRIMARY KEY, event STRING)");
        execute("CREATE TABLE TRG_SOURCE (id LONG PRIMARY KEY, name STRING)");
        execute("CREATE TRIGGER trg_audit BEFORE INSERT ON TRG_SOURCE FOR EACH ROW "
                + "EXECUTE INSERT INTO TRG_AUDIT (id, event) VALUES (1, 'created')");

        execute("INSERT INTO TRG_SOURCE (id, name) VALUES (1, 'alice')");

        assertEquals("created", select("SELECT event FROM TRG_AUDIT WHERE id = 1").get(0).get("event"));
    }

    @Test
    void triggerSurvivesDatabaseRestart() {
        execute("CREATE TABLE TRG_PERSIST (id LONG PRIMARY KEY, marker LONG)");
        execute("create trigger trg_marker before insert on TRG_PERSIST for each row "
                + "execute select 7 as marker");
        database.close();
        database = new Database(tempDir.toString());

        execute("INSERT INTO TRG_PERSIST (id) VALUES (1)");

        assertEquals(7L, select("SELECT marker FROM TRG_PERSIST WHERE id = 1").get(0).get("marker"));
        execute("DROP TRIGGER trg_marker");
        execute("INSERT INTO TRG_PERSIST (id, marker) VALUES (2, 0)");
        assertEquals(0L, select("SELECT marker FROM TRG_PERSIST WHERE id = 2").get(0).get("marker"));
    }
}
