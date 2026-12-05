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
class JsonbSetTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        execute("CREATE TABLE JB_SET (ID LONG PRIMARY KEY, DOC JSONB)");
        execute("INSERT INTO JB_SET (ID, DOC) VALUES "
                + "(1, '{\"key\":\"old\",\"n\":1,\"a\":{\"b\":1}}'), "
                + "(2, '{\"key\":\"keep\"}')");
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    private void execute(String sql) {
        database.executeQuery(sql, null);
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> select(String sql) {
        return (List<Map<String, Object>>) database.executeQuery(sql, null);
    }

    @Test
    void jsonbSetProjectionReturnsMutatedDocument() {
        List<Map<String, Object>> rows = select(
                "SELECT jsonb_set(DOC, '{key}', '\"new\"') AS updated FROM JB_SET WHERE ID = 1");
        assertEquals(1, rows.size());
        String updated = String.valueOf(rows.get(0).get("updated"));
        assertTrue(updated.contains("\"key\":\"new\""), updated);
        assertTrue(updated.contains("\"n\":1"), updated);
    }

    @Test
    void jsonbSetMutatesColumnThroughUpdate() {
        execute("UPDATE JB_SET SET DOC = jsonb_set(DOC, '{key}', '\"changed\"') WHERE ID = 1");
        List<Map<String, Object>> rows = select("SELECT DOC FROM JB_SET WHERE ID = 1");
        assertEquals(1, rows.size());
        assertTrue(String.valueOf(rows.get(0).get("DOC")).contains("\"key\":\"changed\""),
                String.valueOf(rows.get(0)));

        List<Map<String, Object>> untouched = select("SELECT DOC FROM JB_SET WHERE ID = 2");
        assertTrue(String.valueOf(untouched.get(0).get("DOC")).contains("\"key\":\"keep\""));
    }

    @Test
    void jsonbSetSupportsNestedPathsAndArrays() {
        List<Map<String, Object>> rows = select(
                "SELECT jsonb_set(DOC, '{a,b}', '2') AS updated FROM JB_SET WHERE ID = 1");
        assertTrue(String.valueOf(rows.get(0).get("updated")).contains("\"b\":2"),
                String.valueOf(rows.get(0).get("updated")));
    }

    @Test
    void jsonbColumnTypeSurvivesShowCreateTableAndRestart() {
        List<Map<String, Object>> ddl = select("SHOW CREATE TABLE JB_SET");
        assertTrue(String.valueOf(ddl).contains("JSONB"), String.valueOf(ddl));

        database.close();
        database = null;
        database = new Database(tempDir.toString());
        List<Map<String, Object>> rows = select(
                "SELECT DOC->>'key' AS k FROM JB_SET WHERE ID = 1");
        assertEquals("old", String.valueOf(rows.get(0).get("k")));
    }
}
