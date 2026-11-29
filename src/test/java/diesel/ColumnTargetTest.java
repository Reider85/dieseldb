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
class ColumnTargetTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery(
                "CREATE TABLE target_cols (id LONG PRIMARY KEY, code STRING, val LONG)", null);
        database.executeQuery("CREATE UNIQUE INDEX ON target_cols (code)", null);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void conflictBySecondaryColumnUpdatesMatchedRow() {
        database.executeQuery(
                "INSERT INTO target_cols (id, code, val) VALUES (1, 'a', 5)", null);
        database.executeQuery("INSERT INTO target_cols (id, code, val) VALUES (2, 'a', 9) "
                + "ON CONFLICT (code) DO UPDATE SET val = EXCLUDED.val", null);

        List<Map<String, Object>> rows = selectAll();
        assertEquals(1, rows.size());
        assertEquals(1L, ((Number) rows.get(0).get("id")).longValue());
        assertEquals(9L, ((Number) rows.get(0).get("val")).longValue());
    }

    @Test
    void conflictByPkColumnUpdatesMatchedRow() {
        database.executeQuery(
                "INSERT INTO target_cols (id, code, val) VALUES (1, 'a', 5)", null);
        database.executeQuery("INSERT INTO target_cols (id, code, val) VALUES (1, 'b', 9) "
                + "ON CONFLICT (id) DO UPDATE SET code = EXCLUDED.code, val = EXCLUDED.val", null);

        List<Map<String, Object>> rows = selectAll();
        assertEquals(1, rows.size());
        assertEquals("b", rows.get(0).get("code"));
        assertEquals(9L, ((Number) rows.get(0).get("val")).longValue());
    }

    @Test
    void columnTargetIsCaseInsensitive() {
        database.executeQuery(
                "INSERT INTO target_cols (id, code, val) VALUES (1, 'a', 5)", null);
        database.executeQuery("INSERT INTO target_cols (id, code, val) VALUES (2, 'a', 9) "
                + "ON CONFLICT (CODE) DO NOTHING", null);

        assertEquals(1, selectAll().size());
    }

    private List<Map<String, Object>> selectAll() {
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows =
                (List<Map<String, Object>>) database.executeQuery("SELECT * FROM target_cols", null);
        return rows;
    }
}
