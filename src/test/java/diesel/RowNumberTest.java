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
class RowNumberTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE EMP_RN (id LONG PRIMARY KEY, dept STRING, salary LONG)", null);
        insert(1, "IT", 100);
        insert(2, "IT", 200);
        insert(3, "HR", 150);
        insert(4, "HR", 250);
        insert(5, "IT", 300);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void numbersRowsWithinPartitionOrderedBySalaryDesc() {
        List<Map<String, Object>> rows = select(
                "SELECT id, ROW_NUMBER() OVER (PARTITION BY dept ORDER BY salary DESC) AS rn FROM EMP_RN");

        assertEquals(5, rows.size());
        Map<Long, Long> numbers = numbersBy(rows);
        assertEquals(3L, numbers.get(1L));
        assertEquals(2L, numbers.get(2L));
        assertEquals(2L, numbers.get(3L));
        assertEquals(1L, numbers.get(4L));
        assertEquals(1L, numbers.get(5L));
    }

    @Test
    void numbersAllRowsWithoutPartition() {
        List<Map<String, Object>> rows = select(
                "SELECT id, ROW_NUMBER() OVER (ORDER BY salary DESC) AS rn FROM EMP_RN");

        assertEquals(5, rows.size());
        Map<Long, Long> numbers = numbersBy(rows);
        assertEquals(5L, numbers.get(1L));
        assertEquals(3L, numbers.get(2L));
        assertEquals(4L, numbers.get(3L));
        assertEquals(2L, numbers.get(4L));
        assertEquals(1L, numbers.get(5L));
    }

    @Test
    void numbersRowsWithEmptyOverClause() {
        List<Map<String, Object>> rows = select("SELECT id, ROW_NUMBER() OVER () AS rn FROM EMP_RN");

        assertEquals(5, rows.size());
        for (int i = 0; i < rows.size(); i++) {
            assertEquals(i + 1L, ((Number) rows.get(i).get("rn")).longValue());
        }
    }

    private void insert(long id, String dept, long salary) {
        database.executeQuery("INSERT INTO EMP_RN (id, dept, salary) VALUES ("
                + id + ", '" + dept + "', " + salary + ")", null);
    }

    private Map<Long, Long> numbersBy(List<Map<String, Object>> rows) {
        Map<Long, Long> result = new HashMap<>();
        for (Map<String, Object> row : rows) {
            result.put(((Number) row.get("id")).longValue(), ((Number) row.get("rn")).longValue());
        }
        return result;
    }

    private List<Map<String, Object>> select(String sql) {
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows = (List<Map<String, Object>>) database.executeQuery(sql, null);
        return rows;
    }
}
