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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

@Tag("query")
class ConstraintTargetTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery(
                "CREATE TABLE upsert_target (id LONG PRIMARY KEY, code STRING, val LONG)", null);
        database.executeQuery("CREATE UNIQUE INDEX uq_code_idx ON upsert_target (code)", null);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void updatesByConstraintName() {
        database.executeQuery(
                "INSERT INTO upsert_target (id, code, val) VALUES (1, 'a', 5)", null);
        database.executeQuery("INSERT INTO upsert_target (id, code, val) VALUES (2, 'a', 9) "
                + "ON CONFLICT ON CONSTRAINT uq_code_idx DO UPDATE SET val = EXCLUDED.val", null);

        List<Map<String, Object>> rows = selectAll();
        assertEquals(1, rows.size());
        assertEquals(1L, ((Number) rows.get(0).get("id")).longValue());
        assertEquals(9L, ((Number) rows.get(0).get("val")).longValue());
    }

    @Test
    void doesNothingByConstraintName() {
        database.executeQuery(
                "INSERT INTO upsert_target (id, code, val) VALUES (1, 'a', 5)", null);
        database.executeQuery("INSERT INTO upsert_target (id, code, val) VALUES (2, 'a', 9) "
                + "ON CONFLICT ON CONSTRAINT UQ_CODE_IDX DO NOTHING", null);

        List<Map<String, Object>> rows = selectAll();
        assertEquals(1, rows.size());
        assertEquals(5L, ((Number) rows.get(0).get("val")).longValue());
    }

    @Test
    void returnsUpdatedRowByConstraintName() {
        database.executeQuery(
                "INSERT INTO upsert_target (id, code, val) VALUES (1, 'a', 5)", null);
        Object result = database.executeQuery(
                "INSERT INTO upsert_target (id, code, val) VALUES (2, 'a', 9) "
                        + "ON CONFLICT ON CONSTRAINT uq_code_idx "
                        + "DO UPDATE SET val = EXCLUDED.val RETURNING *", null);

        assertNotNull(result);
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows = (List<Map<String, Object>>) result;
        assertEquals(1, rows.size());
        assertEquals(9L, ((Number) rows.get(0).get("val")).longValue());
    }

    @Test
    void unknownConstraintNameFails() {
        assertThrows(IllegalArgumentException.class, () -> database.executeQuery(
                "INSERT INTO upsert_target (id, code, val) VALUES (1, 'a', 5) "
                        + "ON CONFLICT ON CONSTRAINT missing_uq DO NOTHING", null));
    }

    @Test
    void constraintNameSurvivesRestart() {
        database.executeQuery(
                "INSERT INTO upsert_target (id, code, val) VALUES (1, 'a', 5)", null);
        database.close();
        database = new Database(tempDir.toString());

        database.executeQuery("INSERT INTO upsert_target (id, code, val) VALUES (2, 'a', 9) "
                + "ON CONFLICT ON CONSTRAINT uq_code_idx DO UPDATE SET val = EXCLUDED.val", null);

        List<Map<String, Object>> rows = selectAll();
        assertEquals(1, rows.size());
        assertEquals(9L, ((Number) rows.get(0).get("val")).longValue());
    }

    private List<Map<String, Object>> selectAll() {
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows =
                (List<Map<String, Object>>) database.executeQuery("SELECT * FROM upsert_target", null);
        return rows;
    }
}
