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
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Prompt 4 #108: INTERVAL canonical rendering, multiplication and column storage. */
@Tag("query")
class IntervalArithmeticTest {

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
    void oneHourTimesTwoIsTwoHours() {
        assertEquals("2 hours", select("SELECT INTERVAL '1 hour' * 2 AS i").get(0).get("i"));
        assertEquals("2 hours", select("SELECT 2 * INTERVAL '1 hour' AS i").get(0).get("i"));
    }

    @Test
    void compoundLiteralIsCanonicalised() {
        assertEquals("1 day 2 hours", select("SELECT INTERVAL '1 day 2 hours' AS i").get(0).get("i"));
        assertEquals("7 days", select("SELECT INTERVAL '1 week' AS i").get(0).get("i"));
        assertEquals("1 hour 30 minutes", select("SELECT INTERVAL '90 minutes' AS i").get(0).get("i"));
    }

    @Test
    void allDeclaredUnitsAreParsed() {
        assertEquals("1 microsecond", select("SELECT INTERVAL '1 microsecond' AS i").get(0).get("i"));
        assertEquals("1 millisecond", select("SELECT INTERVAL '1 millisecond' AS i").get(0).get("i"));
        assertEquals("1 second", select("SELECT INTERVAL '1 second' AS i").get(0).get("i"));
        assertEquals("1 minute", select("SELECT INTERVAL '1 minute' AS i").get(0).get("i"));
        assertEquals("1 hour", select("SELECT INTERVAL '1 hour' AS i").get(0).get("i"));
        assertEquals("1 day", select("SELECT INTERVAL '1 day' AS i").get(0).get("i"));
        assertEquals("7 days", select("SELECT INTERVAL '1 week' AS i").get(0).get("i"));
        assertEquals("1 month", select("SELECT INTERVAL '1 month' AS i").get(0).get("i"));
        assertEquals("1 year", select("SELECT INTERVAL '1 year' AS i").get(0).get("i"));
    }

    @Test
    void intervalColumnStoresCanonicalValueAndSurvivesRestart() {
        execute("CREATE TABLE T_INTERVAL (ID LONG PRIMARY KEY, D INTERVAL)");
        execute("INSERT INTO T_INTERVAL (ID, D) VALUES (1, '1 day 2 hours')");
        assertEquals("1 day 2 hours", select("SELECT D FROM T_INTERVAL").get(0).get("D"));
        database.close();
        database = new Database(tempDir.toString());
        assertEquals("1 day 2 hours", select("SELECT D FROM T_INTERVAL").get(0).get("D"));
    }

    @Test
    void intervalCastProducesCanonicalValue() {
        execute("CREATE TABLE T_INTERVAL (ID LONG PRIMARY KEY, D INTERVAL)");
        assertEquals("2 hours", select("SELECT '2 hours'::INTERVAL AS i").get(0).get("i"));
        assertTrue(String.valueOf(select("SHOW CREATE TABLE T_INTERVAL").get(0).get("create_table"))
                .contains("D INTERVAL"));
    }
}
