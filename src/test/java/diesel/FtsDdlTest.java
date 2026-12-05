package diesel;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("query")
class FtsDdlTest {

    @TempDir
    Path tempDir;

    private Database database;

    private void open() {
        database = new Database(tempDir.toString());
    }

    private Object execute(String sql) {
        return database.executeQuery(sql, null);
    }

    @SuppressWarnings("unchecked")
    private List<Long> ids(String sql) {
        List<Map<String, Object>> rows = (List<Map<String, Object>>) database.executeQuery(sql, null);
        List<Long> result = new ArrayList<>();
        for (Map<String, Object> row : rows) {
            for (Map.Entry<String, Object> entry : row.entrySet()) {
                if (entry.getKey().equalsIgnoreCase("ID")) {
                    result.add(((Number) entry.getValue()).longValue());
                }
            }
        }
        return result;
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void createFtsIndexAcceptsTextAndLanguageOptions() {
        open();
        execute("CREATE TABLE FTS_DDL (ID LONG PRIMARY KEY, BODY STRING)");
        Object result = execute("CREATE FTS INDEX ON FTS_DDL(BODY) LANGUAGE ru");
        assertTrue(String.valueOf(result).contains("Full-text index"), String.valueOf(result));
        execute("INSERT INTO FTS_DDL (ID, BODY) VALUES (1, 'бегущий вечер')");
        assertEquals(List.of(1L), ids("SELECT ID FROM FTS_DDL WHERE MATCH(BODY) AGAINST('бег')"));
    }

    @Test
    void insertUpdateAndDeleteKeepIndexInSync() {
        open();
        execute("CREATE TABLE FTS_DML (ID LONG PRIMARY KEY, BODY STRING)");
        execute("INSERT INTO FTS_DML (ID, BODY) VALUES (1, 'alpha')");
        execute("CREATE FTS INDEX ON FTS_DML(BODY)");
        assertEquals(List.of(1L), ids("SELECT ID FROM FTS_DML WHERE BODY @@ 'alpha'"));

        execute("INSERT INTO FTS_DML (ID, BODY) VALUES (2, 'beta')");
        assertEquals(List.of(1L, 2L), ids("SELECT ID FROM FTS_DML WHERE BODY @@ 'alpha | beta' ORDER BY ID"));

        execute("UPDATE FTS_DML SET BODY = 'gamma' WHERE ID = 1");
        assertTrue(ids("SELECT ID FROM FTS_DML WHERE BODY @@ 'alpha'").isEmpty());
        assertEquals(List.of(1L), ids("SELECT ID FROM FTS_DML WHERE BODY @@ 'gamma'"));

        execute("DELETE FROM FTS_DML WHERE ID = 1");
        assertTrue(ids("SELECT ID FROM FTS_DML WHERE BODY @@ 'gamma'").isEmpty());
    }

    @Test
    void indexSurvivesDatabaseRestart() {
        open();
        execute("CREATE TABLE FTS_RESTART (ID LONG PRIMARY KEY, BODY STRING)");
        execute("INSERT INTO FTS_RESTART (ID, BODY) VALUES (1, 'alpha beta'), (2, 'gamma')");
        execute("CREATE FTS INDEX ON FTS_RESTART(BODY)");
        database.close();
        database = null;

        open();
        assertEquals(List.of(1L), ids("SELECT ID FROM FTS_RESTART WHERE BODY @@ 'alpha'"));
        assertEquals(List.of(2L), ids("SELECT ID FROM FTS_RESTART WHERE BODY @@ '!alpha'"));
    }
}
