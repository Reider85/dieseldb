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
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("query")
class DropSequenceTest {
    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void createDropThenNextvalFails() {
        database.executeQuery("CREATE SEQUENCE ds_drop START 1", null);
        assertEquals(1L, next("ds_drop"));
        database.executeQuery("DROP SEQUENCE ds_drop", null);
        assertFalse(database.getSequenceManager().hasSequence("ds_drop"));
        IllegalArgumentException error = assertThrows(IllegalArgumentException.class,
                () -> database.executeQuery("SELECT NEXTVAL('ds_drop')", null));
        assertTrue(error.getMessage().contains("not found"), error.getMessage());
    }

    @Test
    void missingSequenceFailsUnlessIfExists() {
        IllegalArgumentException error = assertThrows(IllegalArgumentException.class,
                () -> database.executeQuery("DROP SEQUENCE missing_seq", null));
        assertTrue(error.getMessage().contains("not found"), error.getMessage());
        assertDoesNotThrow(() -> database.executeQuery("DROP SEQUENCE IF EXISTS missing_seq", null));
    }

    @Test
    void caseInsensitiveAndQuotedNamesResolve() {
        database.executeQuery("CREATE SEQUENCE MyDropSeq START 4", null);
        assertEquals(4L, next("mydropseq"));
        database.executeQuery("DROP SEQUENCE \"MYDROPSEQ\"", null);
        assertFalse(database.getSequenceManager().hasSequence("MyDropSeq"));
        assertThrows(IllegalArgumentException.class, () -> next("MyDropSeq"));
    }

    @Test
    void trailingSemicolonIsAccepted() {
        database.executeQuery("CREATE SEQUENCE ds_semi START 2;", null);
        database.executeQuery("DROP SEQUENCE ds_semi;", null);
        assertFalse(database.getSequenceManager().hasSequence("ds_semi"));
    }

    private long next(String name) {
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows = (List<Map<String, Object>>) database.executeQuery(
                "SELECT NEXTVAL('" + name + "')", null);
        return ((Number) rows.get(0).values().iterator().next()).longValue();
    }
}
