package diesel;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("query")
class DropSequencePersistAfterRestartTest {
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
    void droppedSequenceIsNotRestoredAfterRestart() {
        database.executeQuery("CREATE SEQUENCE pers_drop START 5 INCREMENT 2 CACHE 10", null);
        database.executeQuery("SELECT NEXTVAL('pers_drop')", null);
        database.executeQuery("DROP SEQUENCE pers_drop", null);
        database.close();
        database = new Database(tempDir.toString());
        assertFalse(database.getSequenceManager().hasSequence("pers_drop"));
        assertThrows(IllegalArgumentException.class,
                () -> database.executeQuery("SELECT NEXTVAL('pers_drop')", null));
        Object result = assertDoesNotThrow(
                () -> database.executeQuery("DROP SEQUENCE IF EXISTS pers_drop", null));
        assertTrue(String.valueOf(result).contains("skipping DROP"), String.valueOf(result));
    }

    @Test
    void recreatingDroppedNameStartsFromFreshDefinition() {
        database.executeQuery("CREATE SEQUENCE recreated START 100 INCREMENT 1", null);
        database.executeQuery("SELECT NEXTVAL('recreated')", null);
        database.executeQuery("DROP SEQUENCE recreated", null);
        database.close();
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE SEQUENCE recreated START 7 INCREMENT 1", null);
        assertEquals(7L, next("recreated"));
    }

    private long next(String name) {
        @SuppressWarnings("unchecked")
        java.util.List<java.util.Map<String, Object>> rows = (java.util.List<java.util.Map<String, Object>>)
                database.executeQuery("SELECT NEXTVAL('" + name + "')", null);
        return ((Number) rows.get(0).values().iterator().next()).longValue();
    }

}
