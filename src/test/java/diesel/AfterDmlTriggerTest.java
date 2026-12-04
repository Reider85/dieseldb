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

@Tag("query")
class AfterDmlTriggerTest {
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
    void afterInsertSeesNewRow() {
        execute("CREATE TABLE TRG_AUDIT_INS (id LONG PRIMARY KEY, event STRING)");
        execute("CREATE TABLE TRG_SRC_INS (id LONG PRIMARY KEY, name STRING)");
        execute("CREATE TRIGGER trg_ins AFTER INSERT ON TRG_SRC_INS FOR EACH ROW "
                + "EXECUTE INSERT INTO TRG_AUDIT_INS (id, event) VALUES (NEW.id, NEW.name)");

        execute("INSERT INTO TRG_SRC_INS (id, name) VALUES (1, 'alice')");

        assertEquals("alice", select("SELECT event FROM TRG_AUDIT_INS WHERE id = 1").get(0).get("event"));
    }

    @Test
    void afterUpdateSeesOldAndNewRows() {
        execute("CREATE TABLE TRG_AUDIT_UPD (id LONG PRIMARY KEY, event LONG)");
        execute("CREATE TABLE TRG_SRC_UPD (id LONG PRIMARY KEY, val LONG)");
        execute("CREATE TRIGGER trg_upd AFTER UPDATE ON TRG_SRC_UPD FOR EACH ROW "
                + "EXECUTE INSERT INTO TRG_AUDIT_UPD (id, event) VALUES (NEW.id, OLD.val)");
        execute("INSERT INTO TRG_SRC_UPD (id, val) VALUES (1, 5)");

        execute("UPDATE TRG_SRC_UPD SET val = 7 WHERE id = 1");

        Map<String, Object> row = select("SELECT val FROM TRG_SRC_UPD WHERE id = 1").get(0);
        assertEquals(7L, row.get("val"));
        assertEquals(5L, select("SELECT event FROM TRG_AUDIT_UPD WHERE id = 1").get(0).get("event"));
    }

    @Test
    void oneTriggerCanHandleInsertUpdateAndDelete() {
        execute("CREATE TABLE TRG_AUDIT_ALL (id LONG, event STRING)");
        execute("CREATE TABLE TRG_SRC_ALL (id LONG PRIMARY KEY, val LONG)");
        execute("CREATE TRIGGER trg_all AFTER INSERT OR UPDATE OR DELETE ON TRG_SRC_ALL FOR EACH ROW "
                + "EXECUTE INSERT INTO TRG_AUDIT_ALL (id, event) VALUES (0, 'fired')");
        execute("INSERT INTO TRG_SRC_ALL (id, val) VALUES (1, 5)");
        execute("UPDATE TRG_SRC_ALL SET val = 8 WHERE id = 1");
        execute("DELETE FROM TRG_SRC_ALL WHERE id = 1");

        assertEquals(0, select("SELECT id FROM TRG_SRC_ALL").size());
        assertEquals(3, select("SELECT id FROM TRG_AUDIT_ALL").size());
    }
}
