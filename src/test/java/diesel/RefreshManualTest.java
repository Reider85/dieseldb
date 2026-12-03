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
class RefreshManualTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE MV_SRC (id LONG, val LONG)", null);
        database.executeQuery("INSERT INTO MV_SRC (id, val) VALUES (1, 10)", null);
        database.executeQuery("INSERT INTO MV_SRC (id, val) VALUES (2, 20)", null);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void createStoresSelectResultAsTable() {
        database.executeQuery("CREATE MATERIALIZED VIEW MV_TEST AS SELECT id, val FROM MV_SRC", null);

        assertEquals(2, select("SELECT id, val FROM MV_TEST").size());
        assertTrue(database.getCatalog().getTableSchema("MV_TEST").isMaterializedView());
        assertEquals(2L, database.getTable("MV_TEST").getLiveRowCount());
        List<Map<String, Object>> ddl = select("SHOW CREATE TABLE MV_TEST");
        assertTrue(((String) ddl.get(0).get("create_table")).contains("CREATE MATERIALIZED VIEW"));
    }

    @Test
    void refreshMakesNewSourceRowsVisible() {
        database.executeQuery("CREATE MATERIALIZED VIEW MV_TEST AS SELECT id, val FROM MV_SRC", null);
        database.executeQuery("INSERT INTO MV_SRC (id, val) VALUES (3, 30)", null);

        assertEquals(2, select("SELECT id FROM MV_TEST").size());
        database.executeQuery("REFRESH MATERIALIZED VIEW MV_TEST", null);

        List<Map<String, Object>> rows = select("SELECT id, val FROM MV_TEST WHERE id = 3");
        assertEquals(1, rows.size());
        assertEquals(30L, ((Number) rows.get(0).get("val")).longValue());
        assertEquals(3L, database.getTable("MV_TEST").getLiveRowCount());
    }

    @Test
    void refreshRejectsOrdinaryTable() {
        IllegalArgumentException error = org.junit.jupiter.api.Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> database.executeQuery("REFRESH MATERIALIZED VIEW MV_SRC", null));
        assertTrue(error.getMessage().contains("not a materialized view"));
    }

    @Test
    void viewAndDefinitionSurviveRestart() {
        database.executeQuery("CREATE MATERIALIZED VIEW MV_TEST AS SELECT id, val FROM MV_SRC", null);
        database.close();
        database = new Database(tempDir.toString());

        assertTrue(database.getCatalog().getTableSchema("MV_TEST").isMaterializedView());
        database.executeQuery("INSERT INTO MV_SRC (id, val) VALUES (4, 40)", null);
        database.executeQuery("REFRESH MATERIALIZED VIEW MV_TEST", null);
        assertEquals(3, select("SELECT id FROM MV_TEST").size());
    }

    private List<Map<String, Object>> select(String sql) {
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows = (List<Map<String, Object>>) database.executeQuery(sql, null);
        return rows;
    }
}
