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
class DefaultTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE TS_DEFAULT (id LONG PRIMARY KEY, dept STRING, day LONG, amount LONG)", null);
        insert(1, "IT", 1, 100);
        insert(2, "IT", 2, 200);
        insert(3, "HR", 1, 500);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void lagWithoutDefaultReturnsNullOnFirstRow() {
        Map<Long, Object> values = values("LAG(amount)", "prev");
        assertNull(values.get(1L));
        assertNull(values.get(3L));
        assertEquals(100L, values.get(2L));
    }

    @Test
    void leadWithoutDefaultReturnsNullOnLastRow() {
        Map<Long, Object> values = values("LEAD(amount)", "next");
        assertEquals(200L, values.get(1L));
        assertNull(values.get(2L));
        assertNull(values.get(3L));
    }

    @Test
    void explicitDefaultIsUsedAtBoundary() {
        Map<Long, Object> stringDefault = values("LAG(amount, 1, 'N/A')", "prev");
        assertEquals("N/A", stringDefault.get(1L));
        assertEquals("N/A", stringDefault.get(3L));
        assertEquals(100L, stringDefault.get(2L));

        Map<Long, Object> nullDefault = values("LEAD(amount, 1, NULL)", "next");
        assertNull(nullDefault.get(2L));
        assertNull(nullDefault.get(3L));
    }

    private Map<Long, Object> values(String function, String alias) {
        List<Map<String, Object>> rows = select("SELECT id, " + function
                + " OVER (PARTITION BY dept ORDER BY day) AS " + alias + " FROM TS_DEFAULT");
        Map<Long, Object> result = new HashMap<>();
        for (Map<String, Object> row : rows) {
            result.put(((Number) row.get("id")).longValue(), row.get(alias));
        }
        return result;
    }

    private void insert(long id, String dept, long day, long amount) {
        database.executeQuery("INSERT INTO TS_DEFAULT (id, dept, day, amount) VALUES ("
                + id + ", '" + dept + "', " + day + ", " + amount + ")", null);
    }

    private List<Map<String, Object>> select(String sql) {
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows = (List<Map<String, Object>>) database.executeQuery(sql, null);
        return rows;
    }
}
