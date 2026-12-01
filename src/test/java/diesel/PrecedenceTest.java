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
class PrecedenceTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE PR_A (id LONG PRIMARY KEY)", null);
        database.executeQuery("CREATE TABLE PR_B (id LONG PRIMARY KEY)", null);
        database.executeQuery("CREATE TABLE PR_C (id LONG PRIMARY KEY)", null);
        database.executeQuery("INSERT INTO PR_A (id) VALUES (1), (2), (3)", null);
        database.executeQuery("INSERT INTO PR_B (id) VALUES (3), (4), (5)", null);
        database.executeQuery("INSERT INTO PR_C (id) VALUES (3), (5), (6)", null);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void intersectBindsTighterThanUnion() {
        List<Map<String, Object>> rows = select(
                "SELECT id FROM PR_A UNION SELECT id FROM PR_B INTERSECT SELECT id FROM PR_C");

        assertEquals(Set.of(1L, 2L, 3L, 5L), new java.util.HashSet<>(ids(rows)));
    }

    @Test
    void explicitParenthesesMatchPreferredPrecedence() {
        List<Map<String, Object>> implicit = select(
                "SELECT id FROM PR_A UNION SELECT id FROM PR_B INTERSECT SELECT id FROM PR_C");
        List<Map<String, Object>> explicit = select(
                "SELECT id FROM PR_A UNION (SELECT id FROM PR_B INTERSECT SELECT id FROM PR_C)");

        assertEquals(new java.util.HashSet<>(ids(implicit)), new java.util.HashSet<>(ids(explicit)));
    }

    @Test
    void exceptBindsLooserThanIntersect() {
        List<Map<String, Object>> rows = select(
                "SELECT id FROM PR_B EXCEPT SELECT id FROM PR_A INTERSECT SELECT id FROM PR_C");

        assertEquals(Set.of(4L, 5L), new java.util.HashSet<>(ids(rows)));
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
