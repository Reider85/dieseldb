package diesel;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** prompt4 #150: DROP INDEX inside a transaction must be undoable. */
@Tag("query")
class DropInTransactionTest {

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
        database.executeQuery("CREATE HASH INDEX ON USERS (AGE)", null);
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

    private String explain() {
        return (String) database.executeQuery("EXPLAIN SELECT ID FROM USERS WHERE AGE = 25", null);
    }

    @Test
    void rollbackRestoresTheDroppedIndex() {
        UUID tx = begin();
        database.executeQuery("DROP INDEX AGE ON USERS", tx);
        assertFalse(database.getTable("USERS").hasIndexNamed("AGE"),
                "index must be absent while the transaction is open");
        database.executeQuery("ROLLBACK", tx);

        assertTrue(database.getTable("USERS").hasIndexNamed("AGE"),
                "ROLLBACK must restore the index definition");
        assertTrue(database.getTable("USERS").getIndexes().containsKey("AGE"),
                "ROLLBACK must restore the live index structure");
        assertTrue(explain().contains("Hash index on USERS.AGE"),
                "the restored index must be usable by the planner");
    }

    @Test
    void restoredIndexSurvivesReopenAfterRollback() {
        UUID tx = begin();
        database.executeQuery("DROP INDEX AGE ON USERS", tx);
        database.executeQuery("ROLLBACK", tx);
        database.close();
        database = new Database(tempDir.toString());
        assertTrue(database.getTable("USERS").hasIndexNamed("AGE"),
                "ROLLBACK must restore the index on disk as well as in memory");
        assertTrue(explain().contains("Hash index on USERS.AGE"));
    }

    @Test
    void commitKeepsTheIndexDropped() {
        UUID tx = begin();
        database.executeQuery("DROP INDEX AGE ON USERS", tx);
        database.executeQuery("COMMIT", tx);

        assertFalse(database.getTable("USERS").hasIndexNamed("AGE"));
        assertFalse(database.getTable("USERS").getIndexes().containsKey("AGE"));
        assertFalse(explain().contains("Hash index on USERS.AGE"));
    }

    @Test
    void rollbackToSavepointRestoresAnIndexDroppedAfterTheSavepoint() {
        UUID tx = begin();
        database.executeQuery("SAVEPOINT before_drop", tx);
        database.executeQuery("DROP INDEX AGE ON USERS", tx);
        assertFalse(database.getTable("USERS").hasIndexNamed("AGE"));
        database.executeQuery("ROLLBACK TO SAVEPOINT before_drop", tx);
        assertTrue(database.getTable("USERS").hasIndexNamed("AGE"),
                "ROLLBACK TO must replay the undo record newer than the savepoint");
        database.executeQuery("COMMIT", tx);
    }
}
