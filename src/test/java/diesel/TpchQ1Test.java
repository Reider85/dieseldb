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
class TpchQ1Test {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE LINEITEM_Q1 (id LONG PRIMARY KEY, returnflag STRING, "
                + "linestatus STRING, quantity LONG, extendedprice LONG, discount LONG, tax LONG)", null);
        insert(1, "A", "F", 10, 1000, 5, 50);
        insert(2, "A", "F", 20, 2000, 10, 100);
        insert(3, "A", "T", 30, 3000, 15, 150);
        insert(4, "N", "F", 40, 4000, 20, 200);
        insert(5, "N", "F", 50, 5000, 25, 250);
        insert(6, "R", "T", 60, 6000, 30, 300);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void q1ShapedQueryWithWindowAggregatesReturnsExpectedGroupValues() {
        List<Map<String, Object>> rows = select("SELECT id, returnflag, linestatus, "
                + "SUM(quantity) OVER (PARTITION BY returnflag) AS flag_qty, "
                + "AVG(extendedprice) OVER (PARTITION BY returnflag) AS flag_avg_price, "
                + "COUNT(*) OVER (PARTITION BY returnflag, linestatus) AS status_count, "
                + "MIN(discount) OVER (PARTITION BY returnflag) AS min_discount, "
                + "MAX(tax) OVER (PARTITION BY returnflag) AS max_tax "
                + "FROM LINEITEM_Q1");
        assertEquals(6, rows.size());
        Map<Long, Map<String, Object>> byId = new HashMap<>();
        for (Map<String, Object> row : rows) {
            byId.put(((Number) row.get("id")).longValue(), row);
        }
        assertEquals(60L, number(byId, 1, "flag_qty"));
        assertEquals(2000L, number(byId, 1, "flag_avg_price"));
        assertEquals(2L, number(byId, 1, "status_count"));
        assertEquals(5L, number(byId, 1, "min_discount"));
        assertEquals(150L, number(byId, 1, "max_tax"));

        assertEquals(60L, number(byId, 3, "flag_qty"));
        assertEquals(1L, number(byId, 3, "status_count"));

        assertEquals(90L, number(byId, 4, "flag_qty"));
        assertEquals(4500L, number(byId, 4, "flag_avg_price"));
        assertEquals(2L, number(byId, 4, "status_count"));
        assertEquals(20L, number(byId, 4, "min_discount"));
        assertEquals(250L, number(byId, 4, "max_tax"));

        assertEquals(60L, number(byId, 6, "flag_qty"));
        assertEquals(6000L, number(byId, 6, "flag_avg_price"));
        assertEquals(1L, number(byId, 6, "status_count"));
        assertEquals(30L, number(byId, 6, "min_discount"));
        assertEquals(300L, number(byId, 6, "max_tax"));
    }

    private static long number(Map<Long, Map<String, Object>> byId, long id, String column) {
        return ((Number) byId.get(id).get(column)).longValue();
    }

    private void insert(long id, String returnflag, String linestatus, long quantity,
                        long extendedprice, long discount, long tax) {
        database.executeQuery("INSERT INTO LINEITEM_Q1 (id, returnflag, linestatus, quantity, "
                + "extendedprice, discount, tax) VALUES (" + id + ", '" + returnflag + "', '"
                + linestatus + "', " + quantity + ", " + extendedprice + ", " + discount + ", "
                + tax + ")", null);
    }

    private List<Map<String, Object>> select(String sql) {
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows = (List<Map<String, Object>>) database.executeQuery(sql, null);
        return rows;
    }
}
