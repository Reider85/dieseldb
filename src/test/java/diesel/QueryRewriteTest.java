package diesel;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("query")
@Isolated
class QueryRewriteTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE BIG_TABLE (id LONG, val LONG)", null);
        database.executeQuery("INSERT INTO BIG_TABLE (id, val) VALUES (1, 10)", null);
        database.executeQuery("INSERT INTO BIG_TABLE (id, val) VALUES (2, 20)", null);
        database.executeQuery("CREATE MATERIALIZED VIEW MV_CNT AS SELECT COUNT(*) FROM BIG_TABLE", null);
    }

    @AfterEach
    void tearDown() {
        System.clearProperty("materialized_view.query_rewrite");
        System.clearProperty("enable_cbo");
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void countQueryUsesMvAndIsFast() {
        assertEquals(2L, count("SELECT COUNT(*) FROM BIG_TABLE"));
        long best = Long.MAX_VALUE;
        for (int i = 0; i < 15; i++) {
            long start = System.nanoTime();
            count("SELECT COUNT(*) FROM BIG_TABLE");
            long elapsed = System.nanoTime() - start;
            if (i >= 5) {
                best = Math.min(best, elapsed);
            }
        }
        assertTrue(best < 1_000_000L, "rewritten count took " + best + " ns");
        assertTrue(explain("SELECT COUNT(*) FROM BIG_TABLE").contains("MaterializedView Scan MV_CNT"));
    }

    @Test
    void staleMvIsSkippedAndFreshMvIsUsed() {
        database.executeQuery("INSERT INTO BIG_TABLE (id, val) VALUES (3, 30)", null);
        assertEquals(3L, count("SELECT COUNT(*) FROM BIG_TABLE"));
        assertFalse(explain("SELECT COUNT(*) FROM BIG_TABLE").contains("MaterializedView Scan"));

        database.executeQuery("REFRESH MATERIALIZED VIEW MV_CNT", null);
        assertEquals(3L, count("SELECT COUNT(*) FROM BIG_TABLE"));
        assertTrue(explain("SELECT COUNT(*) FROM BIG_TABLE").contains("MaterializedView Scan MV_CNT"));
    }

    @Test
    void rewriteCanBeDisabled() {
        System.setProperty("materialized_view.query_rewrite", "false");
        assertFalse(explain("SELECT COUNT(*) FROM BIG_TABLE").contains("MaterializedView Scan"));

        System.clearProperty("materialized_view.query_rewrite");
        System.setProperty("enable_cbo", "false");
        assertFalse(explain("SELECT COUNT(*) FROM BIG_TABLE").contains("MaterializedView Scan"));
    }

    private long count(String sql) {
        List<Map<String, Object>> rows = select(sql);
        assertEquals(1, rows.size());
        return ((Number) rows.get(0).values().iterator().next()).longValue();
    }

    private String explain(String sql) {
        return (String) database.executeQuery("EXPLAIN " + sql, null);
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> select(String sql) {
        return (List<Map<String, Object>>) database.executeQuery(sql, null);
    }
}
