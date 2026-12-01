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
import java.util.Set;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;

@Tag("query")
class ParensTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE PA_A (id LONG PRIMARY KEY)", null);
        database.executeQuery("CREATE TABLE PA_B (id LONG PRIMARY KEY)", null);
        database.executeQuery("CREATE TABLE PA_C (id LONG PRIMARY KEY)", null);
        database.executeQuery("INSERT INTO PA_A (id) VALUES (1), (2), (3), (4), (5)", null);
        database.executeQuery("INSERT INTO PA_B (id) VALUES (4), (5), (6)", null);
        database.executeQuery("INSERT INTO PA_C (id) VALUES (5), (6), (7)", null);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void parenthesizedUnionThenExceptUsesGroupOrder() {
        List<Map<String, Object>> rows = select(
                "(SELECT id FROM PA_A UNION SELECT id FROM PA_B) EXCEPT SELECT id FROM PA_C");

        assertEquals(Set.of(1L, 2L, 3L, 4L), toSet(rows));
    }

    @Test
    void parenthesizedIntersectInsideUnionUsesGroupOrder() {
        List<Map<String, Object>> rows = select(
                "SELECT id FROM PA_A UNION (SELECT id FROM PA_B INTERSECT SELECT id FROM PA_C)");

        assertEquals(Set.of(1L, 2L, 3L, 4L, 5L, 6L), toSet(rows));
    }

    @Test
    void standaloneParenthesizedExpressionSupportsOuterOrderByAndLimit() {
        List<Map<String, Object>> rows = select(
                "(SELECT id FROM PA_A UNION SELECT id FROM PA_B) ORDER BY id DESC LIMIT 2");

        assertEquals(List.of(6L, 5L), ids(rows));
    }

    private Set<Long> toSet(List<Map<String, Object>> rows) {
        return rows.stream()
                .map(row -> ((Number) row.get("id")).longValue())
                .collect(Collectors.toSet());
    }

    private List<Long> ids(List<Map<String, Object>> rows) {
        return rows.stream()
                .map(row -> ((Number) row.get("id")).longValue())
                .collect(Collectors.toCollection(ArrayList::new));
    }

    private List<Map<String, Object>> select(String sql) {
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows = (List<Map<String, Object>>) database.executeQuery(sql, null);
        return rows;
    }
}
