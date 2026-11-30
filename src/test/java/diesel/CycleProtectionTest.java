package diesel;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("query")
@Isolated
class CycleProtectionTest {

    private static final String LIMIT_PROPERTY = "cte.recursive.max.iterations";

    @TempDir
    Path tempDir;

    private Database database;
    private String previousLimit;

    @BeforeEach
    void setUp() {
        previousLimit = System.getProperty(LIMIT_PROPERTY);
        System.setProperty(LIMIT_PROPERTY, "8");
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE CYCLE (id LONG PRIMARY KEY, parent_id LONG)", null);
        database.executeQuery("INSERT INTO CYCLE (id, parent_id) VALUES (1, 2)", null);
        database.executeQuery("INSERT INTO CYCLE (id, parent_id) VALUES (2, 1)", null);
    }

    @AfterEach
    void tearDown() {
        if (previousLimit == null) {
            System.clearProperty(LIMIT_PROPERTY);
        } else {
            System.setProperty(LIMIT_PROPERTY, previousLimit);
        }
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void unionAllCycleTerminatesAtMaxIterations() {
        long start = System.nanoTime();
        List<Map<String, Object>> rows = select(
                "WITH RECURSIVE walk AS ("
                        + "SELECT id, parent_id FROM CYCLE WHERE id = 1 "
                        + "UNION ALL "
                        + "SELECT id, parent_id FROM CYCLE "
                        + "WHERE parent_id IN (SELECT id FROM walk)) "
                        + "SELECT id FROM walk");
        long elapsedMs = (System.nanoTime() - start) / 1_000_000;

        assertEquals(9, rows.size());
        assertTrue(elapsedMs < 5000, "cyclic CTE took " + elapsedMs + " ms");
    }

    @Test
    void unionTerminatesByDeduplication() {
        List<Map<String, Object>> rows = select(
                "WITH RECURSIVE walk AS ("
                        + "SELECT id, parent_id FROM CYCLE WHERE id = 1 "
                        + "UNION "
                        + "SELECT id, parent_id FROM CYCLE "
                        + "WHERE parent_id IN (SELECT id FROM walk)) "
                        + "SELECT id FROM walk");

        assertEquals(2, rows.size());
    }

    private List<Map<String, Object>> select(String sql) {
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows = (List<Map<String, Object>>) database.executeQuery(sql, null);
        return rows;
    }
}
