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

/** Acceptance tests for prompt4 #150: DROP INDEX end to end. */
@Tag("query")
class DropIndexTest {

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
        execute("CREATE TABLE USERS (ID LONG PRIMARY KEY, NAME STRING, AGE INTEGER)");
        execute("INSERT INTO USERS (ID, NAME, AGE) VALUES (1, 'a', 25)");
        execute("INSERT INTO USERS (ID, NAME, AGE) VALUES (2, 'b', 42)");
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

    private String explain(String sql) {
        return (String) database.executeQuery(sql, null);
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> query(String sql) {
        return (List<Map<String, Object>>) database.executeQuery(sql, null);
    }

    @Test
    void dropIndexMakesSelectUseFullScan() {
        execute("CREATE HASH INDEX ON USERS (AGE)");
        String before = explain("EXPLAIN SELECT ID FROM USERS WHERE AGE = 25");
        assertTrue(before.contains("Hash index on USERS.AGE"), "index must be used before DROP");

        execute("DROP INDEX AGE ON USERS");

        String after = explain("EXPLAIN SELECT ID FROM USERS WHERE AGE = 25");
        assertFalse(after.contains("Hash index on USERS.AGE"), "dropped index must not appear in the plan");
        assertTrue(after.contains("Index: none (full scan)"), "plan must fall back to a full scan");
        assertEquals(1, query("SELECT ID FROM USERS WHERE AGE = 25").size(), "rows stay queryable");
    }

    @Test
    void dropIndexRemovesShowCreateIndexesRow() {
        execute("CREATE HASH INDEX ON USERS (AGE)");
        assertEquals(1, query("SHOW CREATE INDEXES USERS").size());
        execute("DROP INDEX AGE ON USERS");
        assertEquals(0, query("SHOW CREATE INDEXES USERS").size());
    }

    @Test
    void schemaLevelDropFindsTheIndexAcrossTables() {
        execute("CREATE HASH INDEX ON USERS (AGE)");
        execute("DROP INDEX AGE");
        assertFalse(explain("EXPLAIN SELECT ID FROM USERS WHERE AGE = 25")
                .contains("Hash index on USERS.AGE"));
    }

    @Test
    void droppedIndexDoesNotComeBackAfterRestart() {
        execute("CREATE HASH INDEX ON USERS (AGE)");
        execute("DROP INDEX AGE ON USERS");
        database.close();
        database = new Database(tempDir.toString());
        assertFalse(explain("EXPLAIN SELECT ID FROM USERS WHERE AGE = 25")
                .contains("Hash index on USERS.AGE"));
        assertEquals(0, query("SHOW CREATE INDEXES USERS").size());
    }
}
