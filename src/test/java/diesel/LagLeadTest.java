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
import static org.junit.jupiter.api.Assertions.assertNull;

@Tag("query")
class LagLeadTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE TS_LAG (id LONG PRIMARY KEY, dept STRING, day LONG, amount LONG)", null);
        insert(1, "IT", 1, 100);
        insert(2, "IT", 2, 200);
        insert(3, "IT", 3, 300);
        insert(4, "HR", 1, 500);
        insert(5, "HR", 2, 600);
        insert(6, "HR", 3, 700);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void lagReturnsPreviousRowWithinPartition() {
        Map<Long, Object> values = values("LAG(amount)", "prev");

        assertNull(values.get(1L));
        assertEquals(100L, values.get(2L));
        assertEquals(200L, values.get(3L));
        assertNull(values.get(4L));
        assertEquals(500L, values.get(5L));
        assertEquals(600L, values.get(6L));
    }

    @Test
    void leadReturnsNextRowWithinPartition() {
        Map<Long, Object> values = values("LEAD(amount, 1)", "next");

        assertEquals(200L, values.get(1L));
        assertEquals(300L, values.get(2L));
        assertNull(values.get(3L));
        assertEquals(600L, values.get(4L));
        assertEquals(700L, values.get(5L));
        assertNull(values.get(6L));
    }

    @Test
    void offsetAndExplicitDefaultApplyAtPartitionBoundaries() {
        Map<Long, Object> lag = values("LAG(amount, 2, 0)", "lag2");
        assertEquals(0L, lag.get(1L));
        assertEquals(0L, lag.get(2L));
        assertEquals(100L, lag.get(3L));
        assertEquals(500L, lag.get(6L));

        Map<Long, Object> lead = values("LEAD(amount, 2, -1)", "lead2");
        assertEquals(300L, lead.get(1L));
        assertEquals(-1L, lead.get(2L));
        assertEquals(700L, lead.get(4L));
        assertEquals(-1L, lead.get(6L));
    }

    @Test
    void severalNavigationFunctionsCanBeSelectedTogether() {
        List<Map<String, Object>> rows = select("SELECT id, "
                + "LAG(amount, 1) OVER (PARTITION BY dept ORDER BY day) AS prev, "
                + "LAG(amount, 2) OVER (PARTITION BY dept ORDER BY day) AS prev2, "
                + "LEAD(amount, 1) OVER (PARTITION BY dept ORDER BY day) AS next "
                + "FROM TS_LAG");
        assertEquals(6, rows.size());
        Map<Long, Map<String, Object>> byId = new HashMap<>();
        for (Map<String, Object> row : rows) {
            byId.put(((Number) row.get("id")).longValue(), row);
        }
        assertEquals(100L, ((Number) byId.get(3L).get("prev2")).longValue());
        assertNull(byId.get(1L).get("prev"));
        assertEquals(200L, ((Number) byId.get(1L).get("next")).longValue());
    }

    private Map<Long, Object> values(String function, String alias) {
        List<Map<String, Object>> rows = select("SELECT id, " + function
                + " OVER (PARTITION BY dept ORDER BY day) AS " + alias + " FROM TS_LAG");
        Map<Long, Object> result = new HashMap<>();
        for (Map<String, Object> row : rows) {
            result.put(((Number) row.get("id")).longValue(), row.get(alias));
        }
        return result;
    }

    private void insert(long id, String dept, long day, long amount) {
        database.executeQuery("INSERT INTO TS_LAG (id, dept, day, amount) VALUES ("
                + id + ", '" + dept + "', " + day + ", " + amount + ")", null);
    }

    private List<Map<String, Object>> select(String sql) {
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows = (List<Map<String, Object>>) database.executeQuery(sql, null);
        return rows;
    }
}
