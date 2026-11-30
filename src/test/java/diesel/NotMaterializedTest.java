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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("query")
class NotMaterializedTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE CTE_SRC (id LONG PRIMARY KEY, val LONG)", null);
        database.executeQuery("INSERT INTO CTE_SRC (id, val) VALUES (1, 10)", null);
        database.executeQuery("INSERT INTO CTE_SRC (id, val) VALUES (2, 20)", null);
        database.executeQuery("INSERT INTO CTE_SRC (id, val) VALUES (3, 30)", null);
        database.executeQuery("INSERT INTO CTE_SRC (id, val) VALUES (4, 40)", null);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void notMaterializedHintWorks() {
        List<Map<String, Object>> rows = select(
                "WITH high AS NOT MATERIALIZED (SELECT id, val FROM CTE_SRC WHERE val > 15) " +
                        "SELECT id, val FROM high WHERE val < 35");

        assertEquals(2, rows.size());
        assertEquals(2L, ((Number) rows.get(0).get("id")).longValue());
        assertEquals(3L, ((Number) rows.get(1).get("id")).longValue());
    }

    @Test
    void notMaterializedHintWithMultipleReferences() {
        List<Map<String, Object>> rows = select(
                "WITH vals AS NOT MATERIALIZED (SELECT id, val FROM CTE_SRC) " +
                        "SELECT id FROM vals WHERE id IN (SELECT id FROM vals WHERE val >= 20)");

        assertEquals(3, rows.size());
    }

    @Test
    void notMaterializedHintWithRecursiveIsRejected() {
        assertThrows(IllegalArgumentException.class, () -> {
            select("WITH RECURSIVE cte AS NOT MATERIALIZED " +
                    "(SELECT id, val FROM CTE_SRC WHERE id = 1 " +
                    "UNION ALL SELECT id, val FROM CTE_SRC WHERE val IN (SELECT val FROM cte) AND id > 1) " +
                    "SELECT id FROM cte");
        });
    }

    @Test
    void explainWithNotMaterializedCteShowsDecision() {
        String plan = explain(
                "WITH high AS NOT MATERIALIZED (SELECT id, val FROM CTE_SRC WHERE val > 15) " +
                        "SELECT id, val FROM high");

        assertTrue(plan.contains("CTE materialization decisions:"), "plan must show CTE section: " + plan);
        assertTrue(plan.contains("hint=NOT_MATERIALIZED"), "plan must show hint: " + plan);
        assertTrue(plan.contains("INLINE"), "plan must show INLINE mode: " + plan);
    }

    private List<Map<String, Object>> select(String sql) {
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows = (List<Map<String, Object>>) database.executeQuery(sql, null);
        return rows;
    }

    private String explain(String sql) {
        return (String) database.executeQuery("EXPLAIN " + sql, null);
    }
}