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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** prompt4 #151: TRUNCATE TABLE a, b, c empties every listed table in one statement. */
@Tag("query")
class TruncateMultipleTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        for (String table : List.of("TR_A", "TR_B", "TR_C")) {
            try {
                database.dropTable(table);
            } catch (TableNotFoundException ignored) {
                // not created yet
            }
            database.executeQuery("CREATE TABLE " + table + " (ID LONG PRIMARY KEY)", null);
            database.executeQuery("INSERT INTO " + table + " (ID) VALUES (1)", null);
            database.executeQuery("INSERT INTO " + table + " (ID) VALUES (2)", null);
        }
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @SuppressWarnings("unchecked")
    private long count(String table) {
        List<Map<String, Object>> rows = (List<Map<String, Object>>) database.executeQuery(
                "SELECT COUNT(*) FROM " + table, null);
        return ((Number) rows.get(0).values().iterator().next()).longValue();
    }

    @Test
    void allListedTablesAreEmptyAfterOneStatement() {
        String result = (String) database.executeQuery("TRUNCATE TABLE TR_A, TR_B, TR_C", null);
        assertEquals(0, count("TR_A"));
        assertEquals(0, count("TR_B"));
        assertEquals(0, count("TR_C"));
        assertTrue(result.contains("TR_A") && result.contains("TR_B") && result.contains("TR_C"));
    }

    @Test
    void singleTableWithTrailingSemicolonIsAccepted() {
        database.executeQuery("TRUNCATE TABLE TR_A;", null);
        assertEquals(0, count("TR_A"));
        assertEquals(2, count("TR_B"), "unlisted tables must be untouched");
    }

    @Test
    void missingTableFailsWithClearMessage() {
        TableNotFoundException error = assertThrows(TableNotFoundException.class,
                () -> database.executeQuery("TRUNCATE TABLE TR_A, TR_MISSING", null));
        assertTrue(error.getMessage().contains("TR_MISSING"));
    }

    @Test
    void malformedStatementIsRejected() {
        assertThrows(RuntimeException.class,
                () -> database.executeQuery("TRUNCATE TR_A", null));
    }
}
