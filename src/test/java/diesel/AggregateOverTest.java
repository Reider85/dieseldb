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
class AggregateOverTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE TS_AGG (id LONG PRIMARY KEY, dept STRING, amount LONG)", null);
        insert(1, "IT", 100);
        insert(2, "IT", 200);
        insert(3, "IT", 300);
        insert(4, "HR", 500);
        insert(5, "HR", 600);
        insert(6, "HR", 700);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void sumOverPartitionReturnsDeptWideTotal() {
        Map<Long, Object> totals = values("SUM(amount)", "total");

        assertEquals(600L, totals.get(1L));
        assertEquals(600L, totals.get(2L));
        assertEquals(600L, totals.get(3L));
        assertEquals(1800L, totals.get(4L));
        assertEquals(1800L, totals.get(5L));
        assertEquals(1800L, totals.get(6L));
    }

    @Test
    void allFiveAggregatesOverPartition() {
        List<Map<String, Object>> rows = select("SELECT id, "
                + "SUM(amount) OVER (PARTITION BY dept) AS total, "
                + "COUNT(amount) OVER (PARTITION BY dept) AS cnt, "
                + "MIN(amount) OVER (PARTITION BY dept) AS lo, "
                + "MAX(amount) OVER (PARTITION BY dept) AS hi, "
                + "AVG(amount) OVER (PARTITION BY dept) AS avg_amt FROM TS_AGG");
        assertEquals(6, rows.size());
        Map<Long, Map<String, Object>> byId = new HashMap<>();
        for (Map<String, Object> row : rows) {
            byId.put(((Number) row.get("id")).longValue(), row);
        }
        for (long id : new long[]{1L, 2L, 3L}) {
            assertEquals(600L, ((Number) byId.get(id).get("total")).longValue());
            assertEquals(3L, ((Number) byId.get(id).get("cnt")).longValue());
            assertEquals(100L, ((Number) byId.get(id).get("lo")).longValue());
            assertEquals(300L, ((Number) byId.get(id).get("hi")).longValue());
            assertEquals(200L, ((Number) byId.get(id).get("avg_amt")).longValue());
        }
        for (long id : new long[]{4L, 5L, 6L}) {
            assertEquals(1800L, ((Number) byId.get(id).get("total")).longValue());
            assertEquals(500L, ((Number) byId.get(id).get("lo")).longValue());
            assertEquals(700L, ((Number) byId.get(id).get("hi")).longValue());
            assertEquals(600L, ((Number) byId.get(id).get("avg_amt")).longValue());
        }
    }

    @Test
    void aggregateOverEmptyWindowUsesWholeTable() {
        Map<Long, Object> totals = values("SUM(amount)", "total", "OVER ()");

        for (long id = 1; id <= 6; id++) {
            assertEquals(2400L, totals.get(id));
        }
    }

    @Test
    void countStarOverPartitionCountsRows() {
        Map<Long, Object> counts = values("COUNT(*)", "cnt");

        for (long id = 1; id <= 6; id++) {
            assertEquals(3L, counts.get(id));
        }
    }

    private Map<Long, Object> values(String function, String alias) {
        return values(function, alias, "OVER (PARTITION BY dept)");
    }

    private Map<Long, Object> values(String function, String alias, String window) {
        List<Map<String, Object>> rows = select("SELECT id, " + function + " " + window + " AS " + alias
                + " FROM TS_AGG");
        Map<Long, Object> result = new HashMap<>();
        for (Map<String, Object> row : rows) {
            result.put(((Number) row.get("id")).longValue(), row.get(alias));
        }
        return result;
    }

    private void insert(long id, String dept, long amount) {
        database.executeQuery("INSERT INTO TS_AGG (id, dept, amount) VALUES ("
                + id + ", '" + dept + "', " + amount + ")", null);
    }

    private List<Map<String, Object>> select(String sql) {
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows = (List<Map<String, Object>>) database.executeQuery(sql, null);
        return rows;
    }
}
