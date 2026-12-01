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

@Tag("query")
class UnionAllTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE UA_A (id LONG PRIMARY KEY, name STRING)", null);
        database.executeQuery("CREATE TABLE UA_B (id LONG PRIMARY KEY, name STRING)", null);
        database.executeQuery("INSERT INTO UA_A (id, name) VALUES (1, 'a'), (2, 'b'), (3, 'c')", null);
        database.executeQuery("INSERT INTO UA_B (id, name) VALUES (2, 'b'), (3, 'c'), (4, 'd')", null);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void unionAllKeepsDuplicatesAndBranchOrder() {
        List<Map<String, Object>> rows = select("SELECT id FROM UA_A UNION ALL SELECT id FROM UA_B");

        assertEquals(6, rows.size());
        List<Long> ids = new ArrayList<>();
        for (Map<String, Object> row : rows) {
            ids.add(((Number) row.get("id")).longValue());
        }
        assertEquals(List.of(1L, 2L, 3L, 2L, 3L, 4L), ids);
    }

    @Test
    void unionAllIsCaseInsensitive() {
        List<Map<String, Object>> rows = select("select name from ua_b union all select name from ua_a");

        assertEquals(6, rows.size());
        assertEquals("b", rows.get(0).get("name"));
        assertEquals("c", rows.get(5).get("name"));
    }

    @Test
    void mixedUnionAllAndUnionApplyDistinctToAccumulatedResult() {
        List<Map<String, Object>> rows = select(
                "SELECT id FROM UA_A UNION ALL SELECT id FROM UA_B UNION SELECT id FROM UA_A");

        assertEquals(4, rows.size());
    }

    private List<Map<String, Object>> select(String sql) {
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows = (List<Map<String, Object>>) database.executeQuery(sql, null);
        return rows;
    }
}
