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

/**
 * prompt4 #150: deterministic proof that DROP INDEX releases the index from
 * every structure that holds it. No heap-delta threshold (load-sensitive on
 * this machine) — the structural absence is the release criterion.
 */
@Tag("query")
class DropIndexResourceTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        try {
            database.dropTable("USERS");
        } catch (TableNotFoundException ignored) {
            // table may not exist yet
        }
        database.executeQuery("CREATE TABLE USERS (ID LONG PRIMARY KEY, NAME STRING, AGE INTEGER)", null);
        database.executeQuery("INSERT INTO USERS (ID, NAME, AGE) VALUES (1, 'a', 25)", null);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> query(String sql) {
        return (List<Map<String, Object>>) database.executeQuery(sql, null);
    }

    @Test
    void dropRemovesIndexFromEveryMetadataMapAndInvalidatesCachedPlans() {
        database.executeQuery("CREATE HASH INDEX ON USERS (AGE)", null);
        Table table = database.getTable("USERS");
        assertTrue(table.getIndexes().containsKey("AGE"));
        assertTrue(table.hasIndexNamed("AGE"));

        // Warm the query/plan cache before the DROP.
        query("SELECT ID FROM USERS WHERE AGE = 25");
        String planWithIndex = (String) database.executeQuery(
                "EXPLAIN SELECT ID FROM USERS WHERE AGE = 25", null);
        assertTrue(planWithIndex.contains("Hash index on USERS.AGE"));

        database.executeQuery("DROP INDEX AGE ON USERS", null);

        assertFalse(table.getIndexes().containsKey("AGE"), "live index structure must be released");
        assertFalse(table.getIndexDefinitions().containsKey("AGE"), "definition must be released");
        assertFalse(table.hasIndexNamed("AGE"));
        assertEquals(0, query("SHOW CREATE INDEXES USERS").size());
        String planAfterDrop = (String) database.executeQuery(
                "EXPLAIN SELECT ID FROM USERS WHERE AGE = 25", null);
        assertFalse(planAfterDrop.contains("Hash index on USERS.AGE"),
                "cached plans must be invalidated on DROP INDEX");
    }
}
