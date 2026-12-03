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
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("query")
class MvWithIndexTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE MV_IDX_SRC (id LONG, val LONG)", null);
        for (int i = 1; i <= 60; i++) {
            database.executeQuery("INSERT INTO MV_IDX_SRC (id, val) VALUES (" + i + ", " + (i * 10) + ")", null);
        }
        database.executeQuery("CREATE MATERIALIZED VIEW MV_IDX AS SELECT id, val FROM MV_IDX_SRC", null);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void createIndexOnMaterializedViewWorks() {
        database.executeQuery("CREATE INDEX IDX_MV_ID ON MV_IDX (id)", null);

        List<Map<String, Object>> ddl = select("SHOW CREATE INDEXES MV_IDX");
        assertTrue(ddl.stream().anyMatch(row -> ((String) row.get("create_index")).contains("MV_IDX")));
        List<Map<String, Object>> rows = select("SELECT id, val FROM MV_IDX WHERE id = 42");
        assertEquals(1, rows.size());
        assertEquals(420L, ((Number) rows.get(0).get("val")).longValue());
    }

    @Test
    void indexSurvivesRefresh() {
        database.executeQuery("CREATE INDEX IDX_MV_ID ON MV_IDX (id)", null);
        database.executeQuery("INSERT INTO MV_IDX_SRC (id, val) VALUES (61, 610)", null);
        database.executeQuery("REFRESH MATERIALIZED VIEW MV_IDX", null);

        List<Map<String, Object>> rows = select("SELECT id FROM MV_IDX WHERE id = 61");
        assertEquals(1, rows.size());
        assertEquals(61L, ((Number) rows.get(0).get("id")).longValue());
        assertTrue(database.getTable("MV_IDX").getIndexDefinitions().keySet().stream()
                .anyMatch(key -> key.equalsIgnoreCase("id")));
    }

    private List<Map<String, Object>> select(String sql) {
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows = (List<Map<String, Object>>) database.executeQuery(sql, null);
        return rows;
    }
}
