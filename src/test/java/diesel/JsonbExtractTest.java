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
class JsonbExtractTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        execute("CREATE TABLE JB_EXTRACT (ID LONG PRIMARY KEY, DOC JSONB)");
        execute("INSERT INTO JB_EXTRACT (ID, DOC) VALUES "
                + "(1, '{\"name\":\"Alice\",\"age\":30,\"address\":{\"city\":\"SPb\"}}'), "
                + "(2, '{\"name\":\"Bob\",\"age\":40}')");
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
    void arrowReturnsSubDocumentAndDoubleArrowReturnsText() {
        List<Map<String, Object>> rows = select(
                "SELECT DOC->'name' AS name, DOC->>'age' AS age FROM JB_EXTRACT WHERE ID = 1");
        assertEquals(1, rows.size());
        assertEquals("\"Alice\"", String.valueOf(rows.get(0).get("name")));
        assertEquals("30", String.valueOf(rows.get(0).get("age")));
    }

    @Test
    void nestedPathIsExtracted() {
        List<Map<String, Object>> rows = select(
                "SELECT DOC->'{address,city}' AS city FROM JB_EXTRACT WHERE ID = 1");
        assertEquals(1, rows.size());
        assertEquals("\"SPb\"", String.valueOf(rows.get(0).get("city")));
    }

    @Test
    void extractTextWorksInWhereWithoutIndex() {
        List<Map<String, Object>> rows = select(
                "SELECT ID FROM JB_EXTRACT WHERE DOC->>'name' = 'Bob'");
        assertEquals(1, rows.size());
        assertEquals("2", String.valueOf(rows.get(0).get("ID")));
    }

    @Test
    void hiddenComputedKeysAreNotExposedBySelectStar() {
        List<Map<String, Object>> rows = select(
                "SELECT *, DOC->'name' AS extracted FROM JB_EXTRACT WHERE ID = 1");
        assertEquals(1, rows.size());
        assertFalse(rows.get(0).keySet().stream().anyMatch(key -> key.startsWith("__JSONB_")));
        assertTrue(rows.get(0).containsKey("extracted"));
    }
}
