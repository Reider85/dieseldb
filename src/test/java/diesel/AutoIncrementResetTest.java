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

/** prompt4 #151: TRUNCATE resets the table's auto-increment SEQUENCE. */
@Tag("query")
class AutoIncrementResetTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        try {
            database.dropTable("TR_SEQ");
        } catch (TableNotFoundException ignored) {
            // table may not exist yet
        }
        database.executeQuery("CREATE TABLE TR_SEQ (ID LONG PRIMARY KEY, CODE LONG DEFAULT NEXTVAL(tr_seq),"
                + " SEQ_COL LONG SEQUENCE(tr_seq 1 1))", null);
        database.executeQuery("INSERT INTO TR_SEQ (ID, SEQ_COL) VALUES (1, 100)", null);
        database.executeQuery("INSERT INTO TR_SEQ (ID, SEQ_COL) VALUES (2, 101)", null);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @SuppressWarnings("unchecked")
    private long code(long id) {
        List<Map<String, Object>> rows = (List<Map<String, Object>>) database.executeQuery(
                "SELECT CODE FROM TR_SEQ WHERE ID = " + id, null);
        return ((Number) rows.get(0).values().iterator().next()).longValue();
    }

    @Test
    void nextValueStartsFromTheSequenceStartAgain() {
        assertEquals(1L, code(1));
        assertEquals(2L, code(2));

        database.executeQuery("TRUNCATE TABLE TR_SEQ", null);
        database.executeQuery("INSERT INTO TR_SEQ (ID, SEQ_COL) VALUES (1, 100)", null);
        assertEquals(1L, code(1), "the auto-increment counter must be reset by TRUNCATE");
    }

    @Test
    void rollbackRestoresTheAdvancedCounter() {
        String beginResult = (String) database.executeQuery("BEGIN", null);
        UUID tx = UUID.fromString(beginResult.substring("Transaction started: ".length()));
        database.executeQuery("TRUNCATE TABLE TR_SEQ", tx);
        database.executeQuery("ROLLBACK", tx);

        database.executeQuery("INSERT INTO TR_SEQ (ID, SEQ_COL) VALUES (3, 102)", null);
        assertEquals(3L, code(3), "ROLLBACK must restore the pre-truncate counter");
    }

    @Test
    void resetCounterSurvivesRestart() {
        database.executeQuery("TRUNCATE TABLE TR_SEQ", null);
        database.close();
        database = new Database(tempDir.toString());
        database.executeQuery("INSERT INTO TR_SEQ (ID, SEQ_COL) VALUES (1, 100)", null);
        assertEquals(1L, code(1));
    }
}
