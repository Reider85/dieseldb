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
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("query")
class RankTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE EMP_RANK (id LONG PRIMARY KEY, dept STRING, salary LONG)", null);
        insert(1, "IT", 100);
        insert(2, "IT", 200);
        insert(3, "IT", 200);
        insert(4, "IT", 300);
        insert(5, "HR", 100);
        insert(6, "HR", 100);
        insert(7, "HR", 200);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void rankSkipsNumbersAfterTies() {
        Map<Long, Long> ranks = values("RANK()", "rnk");

        assertEquals(4L, ranks.get(1L));
        assertEquals(2L, ranks.get(2L));
        assertEquals(2L, ranks.get(3L));
        assertEquals(1L, ranks.get(4L));
        assertEquals(2L, ranks.get(5L));
        assertEquals(2L, ranks.get(6L));
        assertEquals(1L, ranks.get(7L));
    }

    @Test
    void denseRankDoesNotSkipNumbersAfterTies() {
        Map<Long, Long> ranks = values("DENSE_RANK()", "drnk");

        assertEquals(3L, ranks.get(1L));
        assertEquals(2L, ranks.get(2L));
        assertEquals(2L, ranks.get(3L));
        assertEquals(1L, ranks.get(4L));
        assertEquals(2L, ranks.get(5L));
        assertEquals(2L, ranks.get(6L));
        assertEquals(1L, ranks.get(7L));
    }

    @Test
    void rankAndDenseRankCanBeSelectedTogether() {
        List<Map<String, Object>> rows = select("SELECT id, "
                + "RANK() OVER (PARTITION BY dept ORDER BY salary DESC) AS rnk, "
                + "DENSE_RANK() OVER (PARTITION BY dept ORDER BY salary DESC) AS drnk "
                + "FROM EMP_RANK");

        assertEquals(7, rows.size());
        for (Map<String, Object> row : rows) {
            long rank = ((Number) row.get("rnk")).longValue();
            long denseRank = ((Number) row.get("drnk")).longValue();
            assertTrue(rank >= denseRank, "id=" + row.get("id"));
        }
        assertEquals(4L, ((Number) rows.stream()
                .filter(row -> ((Number) row.get("id")).longValue() == 1L)
                .findFirst().orElseThrow().get("rnk")).longValue());
    }

    private Map<Long, Long> values(String function, String alias) {
        List<Map<String, Object>> rows = select("SELECT id, " + function
                + " OVER (PARTITION BY dept ORDER BY salary DESC) AS " + alias + " FROM EMP_RANK");
        Map<Long, Long> result = new HashMap<>();
        for (Map<String, Object> row : rows) {
            result.put(((Number) row.get("id")).longValue(), ((Number) row.get(alias)).longValue());
        }
        return result;
    }

    private void insert(long id, String dept, long salary) {
        database.executeQuery("INSERT INTO EMP_RANK (id, dept, salary) VALUES ("
                + id + ", '" + dept + "', " + salary + ")", null);
    }

    private List<Map<String, Object>> select(String sql) {
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows = (List<Map<String, Object>>) database.executeQuery(sql, null);
        return rows;
    }
}
