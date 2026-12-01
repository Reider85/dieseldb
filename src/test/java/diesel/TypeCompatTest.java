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
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("query")
class TypeCompatTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE TC_A (id LONG PRIMARY KEY, name STRING)", null);
        database.executeQuery("CREATE TABLE TC_NUM (amount DOUBLE)", null);
        database.executeQuery("CREATE TABLE TC_NULL (id LONG, val STRING)", null);
        database.executeQuery("INSERT INTO TC_A (id, name) VALUES (1, 'a'), (2, 'b')", null);
        database.executeQuery("INSERT INTO TC_NUM (amount) VALUES (5.5), (6.5)", null);
        database.executeQuery("INSERT INTO TC_NULL (id, val) VALUES (1, NULL)", null);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void mismatchedColumnCountReportsClearError() {
        IllegalArgumentException error = assertThrows(IllegalArgumentException.class,
                () -> select("SELECT id FROM TC_A UNION SELECT id, name FROM TC_A"));

        assertTrue(error.getMessage().contains("column count mismatch"), error.getMessage());
    }

    @Test
    void mismatchedColumnTypesReportClearError() {
        IllegalArgumentException error = assertThrows(IllegalArgumentException.class,
                () -> select("SELECT id FROM TC_A UNION SELECT name FROM TC_A"));

        assertTrue(error.getMessage().contains("UNION type mismatch"), error.getMessage());
        assertTrue(error.getMessage().contains("id"), error.getMessage());
    }

    @Test
    void compatibleNumericTypesAreAccepted() {
        List<Map<String, Object>> rows = select("SELECT id FROM TC_A UNION SELECT amount FROM TC_NUM");

        assertEquals(4, rows.size());
    }

    @Test
    void nullValuesAreCompatibleWithAnyType() {
        List<Map<String, Object>> rows = select("SELECT val FROM TC_NULL UNION SELECT id FROM TC_A");

        assertEquals(3, rows.size());
    }

    private List<Map<String, Object>> select(String sql) {
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows = (List<Map<String, Object>>) database.executeQuery(sql, null);
        return rows;
    }
}
