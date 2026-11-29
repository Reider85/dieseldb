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
class UpsertBasicTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery(
                "CREATE TABLE upsert_basic (id LONG PRIMARY KEY, val LONG)", null);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void updatesExistingPrimaryKey() {
        database.executeQuery("INSERT INTO upsert_basic (id, val) VALUES (1, 5)", null);

        database.executeQuery("INSERT INTO upsert_basic (id, val) VALUES (1, 10) "
                + "ON CONFLICT (id) DO UPDATE SET val = EXCLUDED.val", null);

        List<Map<String, Object>> rows = selectAll();
        assertEquals(1, rows.size());
        assertEquals(10L, ((Number) rows.get(0).get("val")).longValue());
    }

    @Test
    void insertsWhenNoConflict() {
        database.executeQuery("INSERT INTO upsert_basic (id, val) VALUES (1, 5) "
                + "ON CONFLICT (id) DO UPDATE SET val = EXCLUDED.val", null);
        database.executeQuery("INSERT INTO upsert_basic (id, val) VALUES (2, 7) "
                + "ON CONFLICT (id) DO UPDATE SET val = EXCLUDED.val", null);

        List<Map<String, Object>> rows = selectAll();
        assertEquals(2, rows.size());
    }

    private List<Map<String, Object>> selectAll() {
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows =
                (List<Map<String, Object>>) database.executeQuery("SELECT * FROM upsert_basic", null);
        return rows;
    }
}
