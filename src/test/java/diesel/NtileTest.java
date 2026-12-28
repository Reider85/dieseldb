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
class NtileTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE EMP_NTILE (id LONG PRIMARY KEY, val LONG, grp LONG)", null);
        for (int i = 1; i <= 100; i++) {
            database.executeQuery("INSERT INTO EMP_NTILE (id, val, grp) VALUES ("
                    + i + ", " + i + ", " + (i <= 50 ? 1 : 2) + ")", null);
        }
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void ntileFourProducesFourEqualBuckets() {
        Map<Long, Long> buckets = buckets("NTILE(4)");

        assertEquals(100, buckets.size());
        for (int id = 1; id <= 100; id++) {
            assertEquals(((id - 1) / 25) + 1L, buckets.get((long) id), "id=" + id);
        }
    }

    @Test
    void ntileThreeDistributesRemainderToFirstBuckets() {
        Map<Long, Long> buckets = buckets("NTILE(3)");

        assertEquals(100, buckets.size());
        for (int id = 1; id <= 100; id++) {
            long expected;
            if (id <= 34) {
                expected = 1L;
            } else if (id <= 67) {
                expected = 2L;
            } else {
                expected = 3L;
            }
            assertEquals(expected, buckets.get((long) id), "id=" + id);
        }
    }

    @Test
    void ntileWorksWithinPartitions() {
        List<Map<String, Object>> rows = select("SELECT id, NTILE(2) OVER "
                + "(PARTITION BY grp ORDER BY id) AS bucket FROM EMP_NTILE");

        assertEquals(100, rows.size());
        for (Map<String, Object> row : rows) {
            long id = ((Number) row.get("id")).longValue();
            long bucket = ((Number) row.get("bucket")).longValue();
            assertEquals(id <= 50 ? ((id - 1) / 25) + 1L : ((id - 51) / 25) + 1L,
                    bucket, "id=" + id);
        }
    }

    private Map<Long, Long> buckets(String function) {
        List<Map<String, Object>> rows = select(
                "SELECT id, " + function + " OVER (ORDER BY id) AS bucket FROM EMP_NTILE");
        Map<Long, Long> result = new HashMap<>();
        for (Map<String, Object> row : rows) {
            result.put(((Number) row.get("id")).longValue(), ((Number) row.get("bucket")).longValue());
        }
        return result;
    }

    private List<Map<String, Object>> select(String sql) {
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows = (List<Map<String, Object>>) database.executeQuery(sql, null);
        return rows;
    }
}
