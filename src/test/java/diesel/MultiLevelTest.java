package diesel;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

@Tag("query")
class MultiLevelTest {
    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE ML_A (id LONG PRIMARY KEY)", null);
        database.executeQuery("CREATE TABLE ML_B (id LONG PRIMARY KEY, "
                + "FOREIGN KEY (id) REFERENCES ML_A(id) ON DELETE CASCADE ON UPDATE CASCADE)", null);
        database.executeQuery("CREATE TABLE ML_C (id LONG PRIMARY KEY, "
                + "FOREIGN KEY (id) REFERENCES ML_B(id) ON DELETE CASCADE ON UPDATE CASCADE)", null);
        database.executeQuery("INSERT INTO ML_A (id) VALUES (1), (2)", null);
        database.executeQuery("INSERT INTO ML_B (id) VALUES (1), (2)", null);
        database.executeQuery("INSERT INTO ML_C (id) VALUES (1), (2)", null);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void deleteCascadesThroughThreeLevels() {
        database.executeQuery("DELETE FROM ML_A WHERE id = 1", null);
        assertEquals(1, select("SELECT id FROM ML_A").size());
        assertEquals(1, select("SELECT id FROM ML_B").size());
        assertEquals(1, select("SELECT id FROM ML_C").size());
        assertEquals(2L, id(select("SELECT id FROM ML_A").get(0)));
        assertEquals(2L, id(select("SELECT id FROM ML_B").get(0)));
        assertEquals(2L, id(select("SELECT id FROM ML_C").get(0)));
    }

    @Test
    void updateCascadesThroughThreeLevels() {
        database.executeQuery("UPDATE ML_A SET id = 10 WHERE id = 1", null);
        assertEquals(2, select("SELECT id FROM ML_A").size());
        assertEquals(2, select("SELECT id FROM ML_B").size());
        assertEquals(2, select("SELECT id FROM ML_C").size());
        assertEquals(10L, id(select("SELECT id FROM ML_A WHERE id = 10").get(0)));
        assertEquals(10L, id(select("SELECT id FROM ML_B WHERE id = 10").get(0)));
        assertEquals(10L, id(select("SELECT id FROM ML_C WHERE id = 10").get(0)));
    }

    private static long id(Map<String, Object> row) {
        return ((Number) row.get("id")).longValue();
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> select(String sql) {
        return (List<Map<String, Object>>) database.executeQuery(sql, null);
    }
}
