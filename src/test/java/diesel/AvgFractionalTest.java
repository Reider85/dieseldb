package diesel;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.math.BigDecimal;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("query")
class AvgFractionalTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE AVG_FRACTION (ID LONG PRIMARY KEY, QTY LONG, AMOUNT INTEGER)", null);
        database.executeQuery("INSERT INTO AVG_FRACTION (ID, QTY, AMOUNT) VALUES (1, 10, 1)", null);
        database.executeQuery("INSERT INTO AVG_FRACTION (ID, QTY, AMOUNT) VALUES (2, 21, 2)", null);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void avgOnIntegralColumnsKeepsFractionalPart() {
        List<Map<String, Object>> rows = select(
                "SELECT AVG(QTY) AS AVG_QTY, AVG(AMOUNT) AS AVG_AMOUNT FROM AVG_FRACTION");
        assertEquals(1, rows.size());
        assertDecimal("15.5", rows.get(0).get("AVG_QTY"));
        assertDecimal("1.5", rows.get(0).get("AVG_AMOUNT"));
    }

    @Test
    void windowAvgOnIntegralColumnKeepsFractionalPart() {
        List<Map<String, Object>> rows = select(
                "SELECT ID, AVG(QTY) OVER () AS AVG_QTY FROM AVG_FRACTION ORDER BY ID");
        assertEquals(2, rows.size());
        for (Map<String, Object> row : rows) {
            assertDecimal("15.5", row.get("AVG_QTY"));
        }
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> select(String sql) {
        return (List<Map<String, Object>>) database.executeQuery(sql, null);
    }

    private static void assertDecimal(String expected, Object actual) {
        assertTrue(actual instanceof BigDecimal, "Expected BigDecimal but got " + actual);
        assertEquals(0, new BigDecimal(expected).compareTo((BigDecimal) actual),
                "Expected " + expected + " but got " + actual);
    }
}
