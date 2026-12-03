package diesel;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("query")
@Isolated
class RefreshEveryTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE MV_EVERY_SRC (id LONG, val LONG)", null);
        database.executeQuery("INSERT INTO MV_EVERY_SRC (id, val) VALUES (1, 10)", null);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void schedulerRefreshesViewAutomatically() {
        database.executeQuery("CREATE MATERIALIZED VIEW MV_EVERY REFRESH EVERY '250 milliseconds' AS "
                + "SELECT id, val FROM MV_EVERY_SRC", null);
        assertEquals(1, select("SELECT id FROM MV_EVERY").size());
        assertEquals("EVERY", database.getCatalog().getTableSchema("MV_EVERY").getMaterializedViewRefreshPolicy());
        assertEquals(1, database.scheduledMaterializedViewCount());

        database.executeQuery("INSERT INTO MV_EVERY_SRC (id, val) VALUES (2, 20)", null);
        await().atMost(10, SECONDS).until(() -> select("SELECT id FROM MV_EVERY").size() == 2);

        List<Map<String, Object>> ddl = select("SHOW CREATE TABLE MV_EVERY");
        assertTrue(((String) ddl.get(0).get("create_table")).contains("REFRESH EVERY '250 milliseconds'"));
    }

    @Test
    void scheduleSurvivesRestart() {
        database.executeQuery("CREATE MATERIALIZED VIEW MV_EVERY2 REFRESH EVERY '250 milliseconds' AS "
                + "SELECT id, val FROM MV_EVERY_SRC", null);
        database.close();
        database = new Database(tempDir.toString());
        database.executeQuery("INSERT INTO MV_EVERY_SRC (id, val) VALUES (3, 30)", null);
        await().atMost(10, SECONDS).until(() -> select("SELECT id FROM MV_EVERY2").size() == 2);
    }

    private List<Map<String, Object>> select(String sql) {
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows = (List<Map<String, Object>>) database.executeQuery(sql, null);
        return rows;
    }
}
