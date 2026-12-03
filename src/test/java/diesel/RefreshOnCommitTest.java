package diesel;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("query")
class RefreshOnCommitTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE MV_COMMIT_SRC (id LONG, val LONG)", null);
        database.executeQuery("INSERT INTO MV_COMMIT_SRC (id, val) VALUES (1, 10)", null);
        database.executeQuery("CREATE MATERIALIZED VIEW MV_COMMIT REFRESH ON COMMIT AS "
                + "SELECT id, val FROM MV_COMMIT_SRC", null);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void commitRefreshesViewWithTransactionWrites() {
        UUID txId = begin();
        database.executeQuery("INSERT INTO MV_COMMIT_SRC (id, val) VALUES (2, 20)", txId);
        assertEquals(1, select("SELECT id FROM MV_COMMIT").size());
        database.executeQuery("COMMIT", txId);

        List<Map<String, Object>> rows = select("SELECT id, val FROM MV_COMMIT WHERE id = 2");
        assertEquals(1, rows.size());
        assertEquals(20L, ((Number) rows.get(0).get("val")).longValue());
    }

    @Test
    void rollbackLeavesViewUntouched() {
        UUID txId = begin();
        database.executeQuery("INSERT INTO MV_COMMIT_SRC (id, val) VALUES (3, 30)", txId);
        database.executeQuery("ROLLBACK", txId);
        assertEquals(1, select("SELECT id FROM MV_COMMIT").size());
    }

    @Test
    void autoCommitInsertRefreshesView() {
        database.executeQuery("INSERT INTO MV_COMMIT_SRC (id, val) VALUES (4, 40)", null);
        assertEquals(2, select("SELECT id FROM MV_COMMIT").size());
    }

    @Test
    void policySurvivesRestartAndAppearsInDdl() {
        List<Map<String, Object>> ddl = select("SHOW CREATE TABLE MV_COMMIT");
        assertTrue(((String) ddl.get(0).get("create_table")).contains("REFRESH ON COMMIT"));
        database.close();
        database = new Database(tempDir.toString());
        database.executeQuery("INSERT INTO MV_COMMIT_SRC (id, val) VALUES (5, 50)", null);
        assertEquals(2, select("SELECT id FROM MV_COMMIT").size());
    }

    private UUID begin() {
        String result = (String) database.executeQuery("BEGIN TRANSACTION", null);
        return UUID.fromString(result.substring("Transaction started: ".length()));
    }

    private List<Map<String, Object>> select(String sql) {
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows = (List<Map<String, Object>>) database.executeQuery(sql, null);
        return rows;
    }
}
