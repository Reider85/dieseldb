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
class FirstLastValueTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE TS_FIRST (id LONG PRIMARY KEY, dept STRING, day LONG, amount LONG)", null);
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
    void firstValueReturnsFirstRowOfPartition() {
        Map<Long, Object> values = values("FIRST_VALUE(amount)", "first_amt");

        assertEquals(300L, values.get(1L));
        assertEquals(300L, values.get(3L));
        assertEquals(700L, values.get(4L));
        assertEquals(700L, values.get(6L));
    }

    @Test
    void lastValueUsesDefaultFrameUpToCurrentRow() {
        Map<Long, Object> values = values("LAST_VALUE(amount)", "last_amt");

        assertEquals(100L, values.get(1L));
        assertEquals(200L, values.get(2L));
        assertEquals(300L, values.get(3L));
        assertEquals(500L, values.get(4L));
        assertEquals(600L, values.get(5L));
        assertEquals(700L, values.get(6L));
    }

    @Test
    void lastValueWithFullPartitionFrameReturnsPartitionTail() {
        Map<Long, Object> values = values("LAST_VALUE(amount)", "last_amt",
                " ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING");

        assertEquals(100L, values.get(1L));
        assertEquals(100L, values.get(3L));
        assertEquals(500L, values.get(4L));
        assertEquals(500L, values.get(6L));
    }

    @Test
    void nthValueIsRelativeToDefaultFrame() {
        Map<Long, Object> second = values("NTH_VALUE(amount, 2)", "second");
        assertNull(second.get(3L));
        assertEquals(200L, second.get(2L));
        assertEquals(200L, second.get(1L));
        assertNull(second.get(6L));
        assertEquals(600L, second.get(5L));
        assertEquals(600L, second.get(4L));

        Map<Long, Object> fourth = values("NTH_VALUE(amount, 4)", "fourth");
        assertNull(fourth.get(1L));
        assertNull(fourth.get(5L));
    }

    private Map<Long, Object> values(String function, String alias) {
        return values(function, alias, "");
    }

    private Map<Long, Object> values(String function, String alias, String frame) {
        List<Map<String, Object>> rows = select("SELECT id, " + function
                + " OVER (PARTITION BY dept ORDER BY day DESC" + frame + ") AS " + alias + " FROM TS_FIRST");
        Map<Long, Object> result = new HashMap<>();
        for (Map<String, Object> row : rows) {
            result.put(((Number) row.get("id")).longValue(), row.get(alias));
        }
        return result;
    }

    private void insert(long id, String dept, long day, long amount) {
        database.executeQuery("INSERT INTO TS_FIRST (id, dept, day, amount) VALUES ("
                + id + ", '" + dept + "', " + day + ", " + amount + ")", null);
    }

    private List<Map<String, Object>> select(String sql) {
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows = (List<Map<String, Object>>) database.executeQuery(sql, null);
        return rows;
    }
}
