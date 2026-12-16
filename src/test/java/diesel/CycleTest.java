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
class CycleTest {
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
    void cycleWrapsAfterMaxValueBackToStart() {
        database.executeQuery("CREATE SEQUENCE cyc START 18 INCREMENT 1 MINVALUE 1 MAXVALUE 20 CYCLE", null);
        assertEquals(18L, next("cyc"));
        assertEquals(19L, next("cyc"));
        assertEquals(20L, next("cyc"));
        assertEquals(18L, next("cyc"));
        assertEquals(19L, next("cyc"));
    }

    @Test
    void noCycleThrowsAfterMaxValue() {
        database.executeQuery("CREATE SEQUENCE finite START 19 INCREMENT 1 MAXVALUE 20 NO CYCLE", null);
        assertEquals(19L, next("finite"));
        assertEquals(20L, next("finite"));
        assertThrows(IllegalArgumentException.class, () -> database.executeQuery(
                "SELECT NEXTVAL('finite')", null));
    }

    private long next(String name) {
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows = (List<Map<String, Object>>) database.executeQuery(
                "SELECT NEXTVAL('" + name + "')", null);
        return ((Number) rows.get(0).values().iterator().next()).longValue();
    }
}
