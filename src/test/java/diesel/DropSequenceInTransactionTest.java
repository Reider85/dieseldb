package diesel;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("query")
class DropSequenceInTransactionTest {
    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE SEQUENCE ds_tx START 1", null);
        database.executeQuery("CREATE TABLE DT_T (id LONG PRIMARY KEY, code LONG DEFAULT NEXTVAL(ds_tx))", null);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void rollbackRestoresSequenceAndDefault() {
        UUID tx = begin();
        database.executeQuery("DROP SEQUENCE ds_tx CASCADE", tx);
        assertFalse(database.getSequenceManager().hasSequence("ds_tx"));
        assertNull(database.getTable("DT_T").getDefaultExpression("code"));
        database.executeQuery("ROLLBACK", tx);

        assertTrue(database.getSequenceManager().hasSequence("ds_tx"));
        assertNotNull(database.getTable("DT_T").getDefaultExpression("code"));
        assertEquals(1L, next("ds_tx"));
    }

    @Test
    void rollbackRestoresDroppedSequenceOnDisk() {
        UUID tx = begin();
        database.executeQuery("DROP SEQUENCE ds_tx CASCADE", tx);
        database.executeQuery("ROLLBACK", tx);
        database.close();
        database = new Database(tempDir.toString());
        assertTrue(database.getSequenceManager().hasSequence("ds_tx"));
        assertEquals(1L, next("ds_tx"));
    }

    @Test
    void commitKeepsDropAndCascadeDurable() {
        UUID tx = begin();
        database.executeQuery("DROP SEQUENCE ds_tx CASCADE", tx);
        database.executeQuery("COMMIT", tx);
        assertFalse(database.getSequenceManager().hasSequence("ds_tx"));
        assertNull(database.getTable("DT_T").getDefaultExpression("code"));
        database.close();
        database = new Database(tempDir.toString());
        assertFalse(database.getSequenceManager().hasSequence("ds_tx"));
        assertNull(database.getTable("DT_T").getDefaultExpression("code"));
    }

    @Test
    void rollbackToSavepointRestoresSequenceAndDefault() {
        UUID tx = begin();
        database.executeQuery("SAVEPOINT before_drop", tx);
        database.executeQuery("DROP SEQUENCE ds_tx CASCADE", tx);
        assertFalse(database.getSequenceManager().hasSequence("ds_tx"));
        database.executeQuery("ROLLBACK TO SAVEPOINT before_drop", tx);
        assertTrue(database.getSequenceManager().hasSequence("ds_tx"));
        assertNotNull(database.getTable("DT_T").getDefaultExpression("code"));
        database.executeQuery("COMMIT", tx);
        assertNotNull(database.getTable("DT_T").getDefaultExpression("code"));
    }

    private UUID begin() {
        String result = (String) database.executeQuery("BEGIN", null);
        return UUID.fromString(result.substring("Transaction started: ".length()));
    }

    private long next(String name) {
        @SuppressWarnings("unchecked")
        java.util.List<java.util.Map<String, Object>> rows = (java.util.List<java.util.Map<String, Object>>)
                database.executeQuery("SELECT NEXTVAL('" + name + "')", null);
        return ((Number) rows.get(0).values().iterator().next()).longValue();
    }
}
