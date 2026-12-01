package diesel;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("query")
class IntersectTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE IT_A (id LONG PRIMARY KEY, name STRING)", null);
        database.executeQuery("CREATE TABLE IT_B (id LONG PRIMARY KEY, name STRING)", null);
        for (long id = 1; id <= 100; id++) {
            database.executeQuery("INSERT INTO IT_A (id, name) VALUES (" + id + ", 'a')", null);
        }
        for (long id = 51; id <= 130; id++) {
            database.executeQuery("INSERT INTO IT_B (id, name) VALUES (" + id + ", 'b')", null);
        }
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void intersectReturnsCommonRowsOnly() {
        List<Map<String, Object>> rows = select("SELECT id FROM IT_A INTERSECT SELECT id FROM IT_B");

        assertEquals(50, rows.size());
        assertEquals(51L, ((Number) rows.get(0).get("id")).longValue());
        assertEquals(100L, ((Number) rows.get(rows.size() - 1).get("id")).longValue());
    }

    @Test
    void intersectIsCaseInsensitiveAndUsesFirstSelectColumnNames() {
        List<Map<String, Object>> rows = select(
                "select id as code from it_a intersect select id from it_b");

        assertEquals(50, rows.size());
        assertTrue(rows.get(0).containsKey("code"));
        assertFalse(rows.get(0).containsKey("id"));
        assertEquals(Set.of(51L, 60L, 100L), rows.stream()
                .filter(row -> Set.of(51L, 60L, 100L).contains(((Number) row.get("code")).longValue()))
                .map(row -> ((Number) row.get("code")).longValue())
                .collect(Collectors.toSet()));
    }

    @Test
    void intersectAllPreservesDuplicatesAndIntersectDistinctRemovesThem() {
        database.executeQuery("CREATE TABLE IT_D1 (val LONG)", null);
        database.executeQuery("CREATE TABLE IT_D2 (val LONG)", null);
        database.executeQuery("INSERT INTO IT_D1 (val) VALUES (1), (1), (1), (2), (2)", null);
        database.executeQuery("INSERT INTO IT_D2 (val) VALUES (1), (1), (2), (3)", null);

        List<Map<String, Object>> all = select("SELECT val FROM IT_D1 INTERSECT ALL SELECT val FROM IT_D2");
        assertEquals(3, all.size());
        assertEquals(2, all.stream().filter(row -> ((Number) row.get("val")).longValue() == 1L).count());
        assertEquals(1, all.stream().filter(row -> ((Number) row.get("val")).longValue() == 2L).count());

        List<Map<String, Object>> distinct = select(
                "SELECT val FROM IT_D1 INTERSECT DISTINCT SELECT val FROM IT_D2");
        assertEquals(2, distinct.size());
    }

    @Test
    void mixedChainHonorsIntersectPrecedence() {
        List<Map<String, Object>> rows = select(
                "SELECT id FROM IT_A UNION ALL SELECT id FROM IT_B INTERSECT SELECT id FROM IT_A WHERE id <= 60");

        assertEquals(110, rows.size());
        assertEquals(2, rows.stream()
                .filter(row -> ((Number) row.get("id")).longValue() == 55L)
                .count());
        assertEquals(1, rows.stream()
                .filter(row -> ((Number) row.get("id")).longValue() == 50L)
                .count());
    }

    @Test
    void explicitParenthesesForceLeftToRightEvaluation() {
        List<Map<String, Object>> rows = select(
                "(SELECT id FROM IT_A UNION ALL SELECT id FROM IT_B) INTERSECT SELECT id FROM IT_A WHERE id <= 60");

        assertEquals(60, rows.size());
        assertEquals(Set.of(1L, 60L), rows.stream()
                .map(row -> ((Number) row.get("id")).longValue())
                .filter(id -> id == 1L || id == 60L)
                .collect(Collectors.toSet()));
    }

    private List<Map<String, Object>> select(String sql) {
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows = (List<Map<String, Object>>) database.executeQuery(sql, null);
        return rows;
    }
}
