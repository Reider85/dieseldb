package diesel;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

@Tag("query")
class RunningTotalTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE TS_RUN (id LONG PRIMARY KEY, day LONG, amount LONG)", null);
        insert(1, 1, 100);
        insert(2, 2, 200);
        insert(3, 3, 300);
        insert(4, 3, 400);
        insert(5, 4, 500);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void rowsUnboundedPrecedingToCurrentRowIsRunningTotal() {
        Map<Long, Object> totals = totals("ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW");

        assertEquals(100L, totals.get(1L));
        assertEquals(300L, totals.get(2L));
        assertEquals(600L, totals.get(3L));
        assertEquals(1000L, totals.get(4L));
        assertEquals(1500L, totals.get(5L));
    }

    @Test
    void defaultRangeFrameIncludesPeerRows() {
        Map<Long, Object> totals = totals(null);

        assertEquals(100L, totals.get(1L));
        assertEquals(300L, totals.get(2L));
        assertEquals(1000L, totals.get(3L));
        assertEquals(1000L, totals.get(4L));
        assertEquals(1500L, totals.get(5L));
    }

    @Test
    void rangeOnePrecedingUsesOrderByValues() {
        Map<Long, Object> totals = totals("RANGE BETWEEN 1 PRECEDING AND CURRENT ROW");

        assertEquals(100L, totals.get(1L));
        assertEquals(300L, totals.get(2L));
        assertEquals(900L, totals.get(3L));
        assertEquals(900L, totals.get(4L));
        assertEquals(1200L, totals.get(5L));
    }

    @Test
    void rowsOnePrecedingToCurrentRowIsSlidingWindow() {
        Map<Long, Object> totals = totals("ROWS BETWEEN 1 PRECEDING AND CURRENT ROW");

        assertEquals(100L, totals.get(1L));
        assertEquals(300L, totals.get(2L));
        assertEquals(500L, totals.get(3L));
        assertEquals(700L, totals.get(4L));
        assertEquals(900L, totals.get(5L));
    }

    private Map<Long, Object> totals(String frame) {
        String window = "ORDER BY day" + (frame == null ? "" : " " + frame);
        List<Map<String, Object>> rows = select("SELECT id, SUM(amount) OVER (" + window + ") AS running"
                + " FROM TS_RUN");
        Map<Long, Object> result = new HashMap<>();
        for (Map<String, Object> row : rows) {
            result.put(((Number) row.get("id")).longValue(), row.get("running"));
        }
        return result;
    }

    private void insert(long id, long day, long amount) {
        database.executeQuery("INSERT INTO TS_RUN (id, day, amount) VALUES ("
                + id + ", " + day + ", " + amount + ")", null);
    }

    private List<Map<String, Object>> select(String sql) {
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows = (List<Map<String, Object>>) database.executeQuery(sql, null);
        return rows;
    }
}
