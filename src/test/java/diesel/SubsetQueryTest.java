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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("query")
class SubsetQueryTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE SRC (id LONG, name STRING, val LONG)", null);
        database.executeQuery("INSERT INTO SRC (id, name, val) VALUES (1, 'a', 10)", null);
        database.executeQuery("INSERT INTO SRC (id, name, val) VALUES (2, 'b', 20)", null);
        database.executeQuery("CREATE MATERIALIZED VIEW MV_ROWS AS SELECT id, name, val FROM SRC", null);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void subsetOfMvColumnsIsRewritten() {
        List<Map<String, Object>> rows = select("SELECT name FROM SRC");
        assertEquals(2, rows.size());
        assertTrue(rows.stream().anyMatch(row -> "a".equals(String.valueOf(row.values().iterator().next()))));
        assertTrue(explain("SELECT name FROM SRC").contains("MaterializedView Scan MV_ROWS"));
    }

    @Test
    void subsetWithWhereUsesMvColumns() {
        List<Map<String, Object>> rows = select("SELECT id FROM SRC WHERE val = 20");
        assertEquals(1, rows.size());
        assertEquals(2L, ((Number) rows.get(0).values().iterator().next()).longValue());
        assertTrue(explain("SELECT id FROM SRC WHERE val = 20").contains("MaterializedView Scan MV_ROWS"));
    }

    @Test
    void aggregateQueryIsNotRewritten() {
        assertFalse(explain("SELECT SUM(val) FROM SRC").contains("MaterializedView Scan"));
    }

    @Test
    void qualifiedProjectionIsNotRewritten() {
        assertFalse(explain("SELECT SRC.id FROM SRC").contains("MaterializedView Scan"));
    }

    private String explain(String sql) {
        return (String) database.executeQuery("EXPLAIN " + sql, null);
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> select(String sql) {
        return (List<Map<String, Object>>) database.executeQuery(sql, null);
    }
}
