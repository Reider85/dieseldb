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

/** prompt4 #151: TRUNCATE inside a transaction must be undoable. */
@Tag("query")
class TruncateInTransactionTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        try {
            database.dropTable("TR_TX");
        } catch (TableNotFoundException ignored) {
            // table may not exist yet
        }
        database.executeQuery("CREATE TABLE TR_TX (ID LONG PRIMARY KEY, NAME STRING)", null);
        database.executeQuery("INSERT INTO TR_TX (ID, NAME) VALUES (1, 'a')", null);
        database.executeQuery("INSERT INTO TR_TX (ID, NAME) VALUES (2, 'b')", null);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    private UUID begin() {
        String result = (String) database.executeQuery("BEGIN", null);
        return UUID.fromString(result.substring("Transaction started: ".length()));
    }

    @SuppressWarnings("unchecked")
    private long count() {
        List<Map<String, Object>> rows = (List<Map<String, Object>>) database.executeQuery(
                "SELECT COUNT(*) FROM TR_TX", null);
        return ((Number) rows.get(0).values().iterator().next()).longValue();
    }

    @Test
    void rollbackRestoresAllRows() {
        UUID tx = begin();
        database.executeQuery("TRUNCATE TABLE TR_TX", tx);
        assertEquals(0, count(), "table must be empty while the transaction is open");
        database.executeQuery("ROLLBACK", tx);
        assertEquals(2, count(), "ROLLBACK must restore every truncated row");
        assertEquals(2, database.getTable("TR_TX").getRawRowCount());
    }

    @Test
    void commitKeepsTheTableEmpty() {
        UUID tx = begin();
        database.executeQuery("TRUNCATE TABLE TR_TX", tx);
        database.executeQuery("COMMIT", tx);
        assertEquals(0, count());
        assertEquals(0, database.getTable("TR_TX").getRawRowCount());
    }

    @Test
    void rollbackToSavepointRestoresRowsTruncatedAfterTheSavepoint() {
        UUID tx = begin();
        database.executeQuery("SAVEPOINT before_truncate", tx);
        database.executeQuery("TRUNCATE TABLE TR_TX", tx);
        assertEquals(0, count());
        database.executeQuery("ROLLBACK TO SAVEPOINT before_truncate", tx);
        assertEquals(2, count(), "ROLLBACK TO must replay the TRUNCATE undo record");
        database.executeQuery("COMMIT", tx);
    }

    @Test
    void restoredRowsSurviveReopenAfterRollback() {
        UUID tx = begin();
        database.executeQuery("TRUNCATE TABLE TR_TX", tx);
        database.executeQuery("ROLLBACK", tx);
        database.close();
        database = new Database(tempDir.toString());
        assertEquals(2, count(), "ROLLBACK must restore rows on disk as well as in memory");
    }
}
