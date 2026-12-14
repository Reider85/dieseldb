package diesel;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * PERSISTENCE acceptance for prompt4 #149: a dropped column (and a CASCADE
 * removed dependency) must not come back after a database reopen.
 */
@Tag("query")
class ColumnDropPersistTest {
    @TempDir
    Path tempDir;

    private Database database;

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void droppedColumnStaysGoneAfterRestart() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE CDP_T (ID LONG PRIMARY KEY, NAME STRING, AGE LONG)", null);
        database.executeQuery("INSERT INTO CDP_T (ID, NAME, AGE) VALUES (1, 'alice', 30)", null);
        database.executeQuery("ALTER TABLE CDP_T DROP COLUMN NAME", null);
        reopen();

        Table reopened = database.getTable("CDP_T");
        assertFalse(reopened.getColumns().contains("NAME"));
        assertFalse(reopened.getColumnTypes().containsKey("NAME"));
        List<Map<String, Object>> rows = select("SELECT * FROM CDP_T");
        assertTrue(rows.stream().noneMatch(row -> row.containsKey("NAME")));
        assertTrue(rows.stream().allMatch(row -> row.containsKey("AGE")));
    }

    @Test
    void cascadeRemovedCheckStaysGoneAfterRestart() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE CDP_C (ID LONG PRIMARY KEY, AGE LONG,"
                + " CONSTRAINT ck_cdp_age CHECK (AGE > 0))", null);
        database.executeQuery("ALTER TABLE CDP_C DROP COLUMN AGE CASCADE", null);
        reopen();

        Table reopened = database.getTable("CDP_C");
        assertFalse(reopened.getColumns().contains("AGE"));
        assertTrue(reopened.getCheckConstraints().isEmpty());
        assertTrue(database.getCatalog().getTableSchema("CDP_C").getCheckConstraints().isEmpty());
    }

    private void reopen() {
        database.close();
        database = new Database(tempDir.toString());
        database.loadTablesFromDisk();
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> select(String sql) {
        return (List<Map<String, Object>>) database.executeQuery(sql, null);
    }
}
