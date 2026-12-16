package diesel;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** prompt4 #150: clear errors for missing indexes and malformed DROP INDEX SQL. */
@Tag("query")
class DropNonExistentTest {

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
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void droppingUnknownIndexFailsWithAClearMessage() {
        IllegalArgumentException error = assertThrows(IllegalArgumentException.class,
                () -> database.executeQuery("DROP INDEX MISSING_IDX ON USERS", null));
        assertTrue(error.getMessage().contains("Index 'MISSING_IDX' not found"),
                "message must name the missing index, got: " + error.getMessage());
    }

    @Test
    void droppingUnknownIndexWithoutTableFailsWithAClearMessage() {
        IllegalArgumentException error = assertThrows(IllegalArgumentException.class,
                () -> database.executeQuery("DROP INDEX MISSING_IDX", null));
        assertTrue(error.getMessage().contains("Index 'MISSING_IDX' not found"));
    }

    @Test
    void ifExistsSuppressesTheMissingIndexError() {
        assertDoesNotThrow(() -> database.executeQuery("DROP INDEX IF EXISTS MISSING_IDX ON USERS", null));
        assertDoesNotThrow(() -> database.executeQuery("DROP INDEX IF EXISTS MISSING_IDX", null));
    }

    @Test
    void droppingIndexOnUnknownTableFails() {
        assertThrows(TableNotFoundException.class,
                () -> database.executeQuery("DROP INDEX AGE ON NO_SUCH_TABLE", null));
    }

    @Test
    void malformedSyntaxIsRejected() {
        assertThrows(SyntaxErrorException.class,
                () -> database.executeQuery("DROP INDEX", null));
        assertThrows(SyntaxErrorException.class,
                () -> database.executeQuery("DROP INDEX AGE ON", null));
    }
}
