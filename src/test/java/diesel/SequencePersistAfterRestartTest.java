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

@Tag("query")
class SequencePersistAfterRestartTest {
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
    void sequenceContinuesAfterRestart() {
        database.executeQuery("CREATE SEQUENCE pers START 1 INCREMENT 1 CACHE 10", null);
        assertEquals(1L, next("pers"));
        assertEquals(2L, next("pers"));
        assertEquals(3L, next("pers"));
        database.close();
        database = new Database(tempDir.toString());
        assertEquals(11L, next("pers"));
        assertEquals(12L, next("pers"));
    }

    @Test
    void definitionAndOptionsSurviveRestart() {
        database.executeQuery("CREATE SEQUENCE opts START 5 INCREMENT 2 MINVALUE 1 MAXVALUE 9 CYCLE CACHE 2", null);
        assertEquals(5L, next("opts"));
        database.close();
        database = new Database(tempDir.toString());
        assertEquals(9L, next("opts"));
        assertEquals(5L, next("opts"));
    }

    @Test
    void currValIsSessionScopedAndEmptyAfterRestart() {
        database.executeQuery("CREATE SEQUENCE sess START 1 INCREMENT 1", null);
        assertEquals(1L, next("sess"));
        assertEquals(1L, value("CURRVAL", "sess"));
        database.close();
        database = new Database(tempDir.toString());
        assertThrows(IllegalArgumentException.class, () -> database.executeQuery("SELECT CURRVAL('sess')", null));
        assertEquals(2L, next("sess"));
    }

    private long next(String name) {
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows = (List<Map<String, Object>>) database.executeQuery(
                "SELECT NEXTVAL('" + name + "')", null);
        return ((Number) rows.get(0).values().iterator().next()).longValue();
    }

    private long value(String function, String name) {
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows = (List<Map<String, Object>>) database.executeQuery(
                "SELECT " + function + "('" + name + "')", null);
        return ((Number) rows.get(0).values().iterator().next()).longValue();
    }
}
