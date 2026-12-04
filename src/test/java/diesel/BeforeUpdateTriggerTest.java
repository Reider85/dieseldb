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
class BeforeUpdateTriggerTest {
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
    void projectionUpdatesNewRowBeforeWrite() {
        execute("CREATE TABLE TRG_UPD (id LONG PRIMARY KEY, val LONG, touched STRING)");
        execute("INSERT INTO TRG_UPD (id, val, touched) VALUES (1, 1, 'no')");
        execute("CREATE TRIGGER trg_touch BEFORE UPDATE ON TRG_UPD FOR EACH ROW "
                + "EXECUTE SELECT 'yes' AS touched");

        execute("UPDATE TRG_UPD SET val = 2 WHERE id = 1");

        Map<String, Object> row = select("SELECT val, touched FROM TRG_UPD WHERE id = 1").get(0);
        assertEquals(2L, row.get("val"));
        assertEquals("yes", row.get("touched"));
    }

    @Test
    void failingTriggerBodyCancelsTheUpdate() {
        execute("CREATE TABLE TRG_CANCEL (id LONG PRIMARY KEY, val LONG)");
        execute("INSERT INTO TRG_CANCEL (id, val) VALUES (1, 5)");
        execute("CREATE TRIGGER trg_cancel BEFORE UPDATE ON TRG_CANCEL FOR EACH ROW "
                + "EXECUTE SELECT 1 / 0 AS val");

        assertThrows(ArithmeticException.class,
                () -> execute("UPDATE TRG_CANCEL SET val = 9 WHERE id = 1"));

        assertEquals(5L, select("SELECT val FROM TRG_CANCEL WHERE id = 1").get(0).get("val"));
    }

    @Test
    void insertOrUpdateTriggerFiresForBothEvents() {
        execute("CREATE TABLE TRG_BOTH (id LONG PRIMARY KEY, val LONG, marker LONG)");
        execute("CREATE TRIGGER trg_both BEFORE INSERT OR UPDATE ON TRG_BOTH FOR EACH ROW "
                + "EXECUTE SELECT 99 AS marker");

        execute("INSERT INTO TRG_BOTH (id, val) VALUES (1, 5)");
        assertEquals(99L, select("SELECT marker FROM TRG_BOTH WHERE id = 1").get(0).get("marker"));

        execute("UPDATE TRG_BOTH SET val = 6 WHERE id = 1");
        Map<String, Object> row = select("SELECT val, marker FROM TRG_BOTH WHERE id = 1").get(0);
        assertEquals(6L, row.get("val"));
        assertEquals(99L, row.get("marker"));
    }

    @Test
    void oldRowReferenceIsAvailableToBeforeUpdateTrigger() {
        execute("CREATE TABLE TRG_OLD (id LONG PRIMARY KEY, val LONG, previous LONG)");
        execute("INSERT INTO TRG_OLD (id, val, previous) VALUES (1, 5, 0)");
        execute("CREATE TRIGGER trg_old BEFORE UPDATE ON TRG_OLD FOR EACH ROW "
                + "EXECUTE SELECT OLD.val AS previous");

        execute("UPDATE TRG_OLD SET val = 7 WHERE id = 1");

        Map<String, Object> row = select("SELECT val, previous FROM TRG_OLD WHERE id = 1").get(0);
        assertEquals(7L, row.get("val"));
        assertEquals(5L, row.get("previous"));
    }
}
