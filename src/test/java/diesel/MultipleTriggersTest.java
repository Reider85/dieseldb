package diesel;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

@Tag("query")
class MultipleTriggersTest {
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
    void threeAfterTriggersRunInPriorityOrder() {
        execute("CREATE TABLE TRG_MULTI (id LONG PRIMARY KEY, val LONG)");
        execute("CREATE TABLE TRG_LOG (id LONG PRIMARY KEY, event STRING)");
        execute("CREATE TRIGGER trg_high AFTER INSERT ON TRG_MULTI FOR EACH ROW PRIORITY 30 "
                + "EXECUTE INSERT INTO TRG_LOG (id, event) VALUES (3, 'high')");
        execute("CREATE TRIGGER trg_low AFTER INSERT ON TRG_MULTI FOR EACH ROW PRIORITY 10 "
                + "EXECUTE INSERT INTO TRG_LOG (id, event) VALUES (1, 'low')");
        execute("CREATE TRIGGER trg_mid AFTER INSERT ON TRG_MULTI FOR EACH ROW PRIORITY 20 "
                + "EXECUTE INSERT INTO TRG_LOG (id, event) VALUES (2, 'mid')");

        execute("INSERT INTO TRG_MULTI (id, val) VALUES (1, 5)");

        List<String> events = new ArrayList<>();
        for (Map<String, Object> row : select("SELECT event FROM TRG_LOG")) {
            events.add(row.get("event").toString());
        }
        assertEquals(List.of("low", "mid", "high"), events);
    }

    @Test
    void equalPrioritiesKeepCreationOrder() {
        execute("CREATE TABLE TRG_TIES (id LONG PRIMARY KEY, val LONG)");
        execute("CREATE TABLE TRG_LOG2 (id LONG PRIMARY KEY, event STRING)");
        execute("CREATE TRIGGER trg_first AFTER INSERT ON TRG_TIES FOR EACH ROW "
                + "EXECUTE INSERT INTO TRG_LOG2 (id, event) VALUES (1, 'first')");
        execute("CREATE TRIGGER trg_second AFTER INSERT ON TRG_TIES FOR EACH ROW "
                + "EXECUTE INSERT INTO TRG_LOG2 (id, event) VALUES (2, 'second')");

        execute("INSERT INTO TRG_TIES (id, val) VALUES (1, 5)");

        List<String> events = new ArrayList<>();
        for (Map<String, Object> row : select("SELECT event FROM TRG_LOG2")) {
            events.add(row.get("event").toString());
        }
        assertEquals(List.of("first", "second"), events);
    }

    @Test
    void beforeTriggersIgnorePriorityAndKeepCreationOrder() {
        execute("CREATE TABLE TRG_BEFORE_PRIORITY (id LONG PRIMARY KEY, marker LONG)");
        execute("CREATE TRIGGER trg_bp_first BEFORE INSERT ON TRG_BEFORE_PRIORITY FOR EACH ROW PRIORITY 30 "
                + "EXECUTE SELECT 1 AS marker");
        execute("CREATE TRIGGER trg_bp_second BEFORE INSERT ON TRG_BEFORE_PRIORITY FOR EACH ROW PRIORITY 10 "
                + "EXECUTE SELECT 2 AS marker");

        execute("INSERT INTO TRG_BEFORE_PRIORITY (id) VALUES (1)");

        assertEquals(2L, select("SELECT marker FROM TRG_BEFORE_PRIORITY WHERE id = 1").get(0).get("marker"));
    }
}
