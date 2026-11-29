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

@Tag("query")
class UpsertNothingTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery(
                "CREATE TABLE upsert_nothing (id LONG PRIMARY KEY, code STRING, val LONG)", null);
        database.executeQuery("CREATE UNIQUE INDEX ON upsert_nothing (code)", null);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void silentlySkipsOnPrimaryKeyConflict() {
        database.executeQuery(
                "INSERT INTO upsert_nothing (id, code, val) VALUES (1, 'a', 5)", null);

        database.executeQuery("INSERT INTO upsert_nothing (id, code, val) VALUES (1, 'b', 9) "
                + "ON CONFLICT (id) DO NOTHING", null);

        List<Map<String, Object>> rows = selectAll();
        assertEquals(1, rows.size());
        assertEquals("a", rows.get(0).get("code"));
        assertEquals(5L, ((Number) rows.get(0).get("val")).longValue());
    }

    @Test
    void silentlySkipsOnAnyUniqueConflictWithoutTarget() {
        database.executeQuery(
                "INSERT INTO upsert_nothing (id, code, val) VALUES (1, 'a', 5)", null);

        database.executeQuery("INSERT INTO upsert_nothing (id, code, val) VALUES (2, 'a', 9) "
                + "ON CONFLICT DO NOTHING", null);

        assertEquals(1, selectAll().size());
    }

    @Test
    void insertsWhenNoConflict() {
        database.executeQuery("INSERT INTO upsert_nothing (id, code, val) VALUES (1, 'a', 5) "
                + "ON CONFLICT (id) DO NOTHING", null);

        assertEquals(1, selectAll().size());
    }

    private List<Map<String, Object>> selectAll() {
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows =
                (List<Map<String, Object>>) database.executeQuery("SELECT * FROM upsert_nothing", null);
        return rows;
    }
}
