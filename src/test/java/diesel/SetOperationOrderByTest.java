package diesel;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("query")
class SetOperationOrderByTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE SO_A (id LONG PRIMARY KEY)", null);
        database.executeQuery("CREATE TABLE SO_B (id LONG PRIMARY KEY)", null);
        database.executeQuery("INSERT INTO SO_A (id) VALUES (1), (2), (3)", null);
        database.executeQuery("INSERT INTO SO_B (id) VALUES (2), (3), (4)", null);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void outerOrderByLimitAndOffsetApplyToWholeUnion() {
        List<Map<String, Object>> rows = select(
                "SELECT id FROM SO_A UNION ALL SELECT id FROM SO_B ORDER BY id DESC LIMIT 3 OFFSET 1");

        assertEquals(List.of(3L, 3L, 2L), ids(rows));
    }

    @Test
    void outerLimitWithoutOrderByKeepsBranchOrder() {
        List<Map<String, Object>> rows = select("SELECT id FROM SO_A UNION ALL SELECT id FROM SO_B LIMIT 2");

        assertEquals(List.of(1L, 2L), ids(rows));
    }

    @Test
    void outerOrderByAcceptsAliasFromFirstSelect() {
        List<Map<String, Object>> rows = select(
                "SELECT id AS code FROM SO_A UNION ALL SELECT id FROM SO_B ORDER BY code ASC LIMIT 2");

        assertEquals(List.of(1L, 2L), ids(rows));
    }

    @Test
    void unknownOrderByColumnReportsClearError() {
        IllegalArgumentException error = assertThrows(IllegalArgumentException.class,
                () -> select("SELECT id FROM SO_A UNION ALL SELECT id FROM SO_B ORDER BY missing"));

        assertTrue(error.getMessage().contains("Unknown column"), error.getMessage());
    }

    private List<Long> ids(List<Map<String, Object>> rows) {
        List<Long> result = new ArrayList<>();
        for (Map<String, Object> row : rows) {
            result.add(((Number) row.get(row.containsKey("code") ? "code" : "id")).longValue());
        }
        return result;
    }

    private List<Map<String, Object>> select(String sql) {
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows = (List<Map<String, Object>>) database.executeQuery(sql, null);
        return rows;
    }
}
