package diesel;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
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
class JsonbContainmentTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        execute("CREATE TABLE JB_CONTAIN (ID LONG PRIMARY KEY, DOC JSONB)");
        execute("INSERT INTO JB_CONTAIN (ID, DOC) VALUES "
                + "(1, '{\"key\":\"value\",\"n\":1}'), "
                + "(2, '{\"key\":\"other\",\"n\":2}'), "
                + "(3, '{\"other\":\"value\",\"n\":3}')");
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

    private List<Long> ids(String sql) {
        List<Long> result = new ArrayList<>();
        for (Map<String, Object> row : select(sql)) {
            result.add(((Number) row.get("ID")).longValue());
        }
        return result;
    }

    @Test
    void containmentMatchesOnlyRowsWithAllPairs() {
        assertEquals(List.of(1L), ids("SELECT ID FROM JB_CONTAIN WHERE DOC @> '{\"key\":\"value\"}'"));
        assertEquals(List.of(2L), ids("SELECT ID FROM JB_CONTAIN WHERE DOC @> '{\"key\":\"other\",\"n\":2}'"));
        assertTrue(ids("SELECT ID FROM JB_CONTAIN WHERE DOC @> '{\"key\":\"missing\"}'").isEmpty());
    }

    @Test
    void keyExistsOperatorAndFunctionAliasAgree() {
        assertEquals(List.of(1L, 2L), ids("SELECT ID FROM JB_CONTAIN WHERE DOC ? 'key' ORDER BY ID"));
        List<Map<String, Object>> rows = select(
                "SELECT jsonb_has_key(DOC, 'key') AS has_key FROM JB_CONTAIN WHERE ID = 2");
        assertEquals(1, rows.size());
        assertEquals(Boolean.TRUE, rows.get(0).get("has_key"));
    }

    @Test
    void ginIndexServesContainmentPredicate() {
        execute("CREATE GIN INDEX ON JB_CONTAIN(DOC)");
        assertEquals(List.of(1L), ids("SELECT ID FROM JB_CONTAIN WHERE DOC @> '{\"key\":\"value\"}'"));
        assertEquals(List.of(1L, 2L), ids("SELECT ID FROM JB_CONTAIN WHERE DOC ? 'key' ORDER BY ID"));
        String plan = String.valueOf(database.executeQuery(
                "EXPLAIN SELECT ID FROM JB_CONTAIN WHERE DOC @> '{\"key\":\"value\"}'", null));
        assertTrue(plan.contains("JSONB filter"), plan);
    }

    @Test
    void ginIndexStaysInSyncAndSurvivesRestart() {
        execute("CREATE GIN INDEX ON JB_CONTAIN(DOC)");
        execute("INSERT INTO JB_CONTAIN (ID, DOC) VALUES (4, '{\"key\":\"value\",\"n\":4}')");
        assertEquals(List.of(1L, 4L), ids("SELECT ID FROM JB_CONTAIN WHERE DOC @> '{\"key\":\"value\"}' ORDER BY ID"));

        execute("UPDATE JB_CONTAIN SET DOC = '{\"key\":\"other\",\"n\":1}' WHERE ID = 1");
        assertEquals(List.of(4L), ids("SELECT ID FROM JB_CONTAIN WHERE DOC @> '{\"key\":\"value\"}'"));

        database.close();
        database = null;
        database = new Database(tempDir.toString());
        assertEquals(List.of(4L), ids("SELECT ID FROM JB_CONTAIN WHERE DOC @> '{\"key\":\"value\"}'"));
    }

    @Test
    void containmentCombinesWithRegularConditions() {
        assertEquals(List.of(2L), ids(
                "SELECT ID FROM JB_CONTAIN WHERE DOC @> '{\"n\":2}' AND ID > 1"));
    }
}
