package diesel;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** Prompt 4 #108: INTERVAL literals and TIMESTAMP arithmetic. */
@Tag("query")
class IntervalTest {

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

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> select(String sql) {
        return (List<Map<String, Object>>) database.executeQuery(sql, null);
    }

    @Test
    void timestampPlusIntervalDay() {
        Object value = select("SELECT TIMESTAMP '2024-01-01' + INTERVAL '1 day' AS ts").get(0).get("ts");
        assertEquals(LocalDateTime.of(2024, 1, 2, 0, 0), value);
    }

    @Test
    void timestampMinusIntervalAndReverseOrder() {
        assertEquals(LocalDateTime.of(2023, 12, 31, 0, 0),
                select("SELECT TIMESTAMP '2024-01-01' - INTERVAL '1 day' AS ts").get(0).get("ts"));
        assertEquals(LocalDateTime.of(2024, 1, 2, 0, 0),
                select("SELECT INTERVAL '1 day' + TIMESTAMP '2024-01-01' AS ts").get(0).get("ts"));
    }

    @Test
    void timestampArithmeticWithCompoundAndCalendarUnits() {
        assertEquals(LocalDateTime.of(2024, 1, 1, 2, 0),
                select("SELECT TIMESTAMP '2024-01-01' + INTERVAL '2 hours' AS ts").get(0).get("ts"));
        assertEquals(LocalDateTime.of(2024, 1, 2, 2, 30),
                select("SELECT TIMESTAMP '2024-01-01' + INTERVAL '1 day 2 hours 30 minutes' AS ts").get(0).get("ts"));
        assertEquals(LocalDateTime.of(2024, 2, 1, 0, 0),
                select("SELECT TIMESTAMP '2024-01-01' + INTERVAL '1 month' AS ts").get(0).get("ts"));
        assertEquals(LocalDateTime.of(2025, 1, 1, 0, 0),
                select("SELECT TIMESTAMP '2024-01-01' + INTERVAL '1 year' AS ts").get(0).get("ts"));
    }

    @Test
    void timestampWithTimeComponent() {
        assertEquals(LocalDateTime.of(2024, 1, 1, 3, 0),
                select("SELECT TIMESTAMP '2024-01-01 01:00:00' + INTERVAL '2 hours' AS ts").get(0).get("ts"));
    }
}
