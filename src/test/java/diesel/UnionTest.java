package diesel;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("query")
class UnionTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE UT_A (id LONG PRIMARY KEY, name STRING, val STRING)", null);
        database.executeQuery("CREATE TABLE UT_B (id LONG PRIMARY KEY, name STRING, val STRING)", null);
        database.executeQuery("CREATE TABLE UT_C (id LONG PRIMARY KEY, name STRING, val STRING)", null);
        database.executeQuery("INSERT INTO UT_A (id, name, val) VALUES (1, 'a', 'same'), (2, 'b', NULL)", null);
        database.executeQuery("INSERT INTO UT_B (id, name, val) VALUES (2, 'b', 'same'), (3, 'c', NULL)", null);
        database.executeQuery("INSERT INTO UT_C (id, name, val) VALUES (3, 'c', 'other'), (4, 'd', 'other')", null);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void unionRemovesDuplicatesAcrossSelects() {
        List<Map<String, Object>> rows = select("SELECT id FROM UT_A UNION SELECT id FROM UT_B");

        assertEquals(3, rows.size());
        Set<Long> ids = new HashSet<>();
        for (Map<String, Object> row : rows) {
            ids.add(((Number) row.get("id")).longValue());
        }
        assertEquals(Set.of(1L, 2L, 3L), ids);
    }

    @Test
    void unionUsesColumnNamesFromFirstSelect() {
        List<Map<String, Object>> rows = select(
                "SELECT id AS code, name FROM UT_A UNION SELECT id, name FROM UT_B");

        assertEquals(3, rows.size());
        Map<String, Object> last = rows.get(rows.size() - 1);
        assertTrue(last.containsKey("code"));
        assertFalse(last.containsKey("id"));
        assertEquals(3L, ((Number) last.get("code")).longValue());
        assertEquals("c", last.get("name"));
    }

    @Test
    void unionTreatsNullAsEqualValue() {
        List<Map<String, Object>> rows = select("SELECT val FROM UT_A UNION SELECT val FROM UT_B");

        assertEquals(2, rows.size());
        assertEquals(1, rows.stream().filter(row -> row.get("val") == null).count());
        assertEquals(1, rows.stream().filter(row -> "same".equals(row.get("val"))).count());
    }

    @Test
    void lowercaseUnionAndThreeBranchesAreSupported() {
        List<Map<String, Object>> rows = select(
                "select id from ut_a union select id from ut_b union all select id from ut_c");

        assertEquals(5, rows.size());
        assertEquals(Set.of(1L, 2L, 3L, 4L), rows.stream()
                .map(row -> ((Number) row.get("id")).longValue())
                .collect(Collectors.toSet()));
    }

    @Test
    void parenthesizedBranchesAreSupported() {
        List<Map<String, Object>> rows = select("(SELECT id FROM UT_A) UNION (SELECT id FROM UT_B)");

        assertEquals(3, rows.size());
    }

    private List<Map<String, Object>> select(String sql) {
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows = (List<Map<String, Object>>) database.executeQuery(sql, null);
        return rows;
    }
}
