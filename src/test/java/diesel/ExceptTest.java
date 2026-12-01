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

@Tag("query")
class ExceptTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE ET_A (id LONG PRIMARY KEY, name STRING)", null);
        database.executeQuery("CREATE TABLE ET_B (id LONG PRIMARY KEY, name STRING)", null);
        for (long id = 1; id <= 100; id++) {
            database.executeQuery("INSERT INTO ET_A (id, name) VALUES (" + id + ", 'a')", null);
        }
        for (long id = 51; id <= 100; id++) {
            database.executeQuery("INSERT INTO ET_B (id, name) VALUES (" + id + ", 'b')", null);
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
    void exceptReturnsRowsOnlyInFirstSelect() {
        List<Map<String, Object>> rows = select("SELECT id FROM ET_A EXCEPT SELECT id FROM ET_B");

        assertEquals(50, rows.size());
        assertEquals(1L, ((Number) rows.get(0).get("id")).longValue());
        assertEquals(50L, ((Number) rows.get(rows.size() - 1).get("id")).longValue());
    }

    @Test
    void exceptIsCaseInsensitive() {
        List<Map<String, Object>> rows = select("select id from et_a except select id from et_b");

        assertEquals(50, rows.size());
        assertEquals(Set.of(1L, 25L, 50L), rows.stream()
                .map(row -> ((Number) row.get("id")).longValue())
                .filter(id -> id == 1L || id == 25L || id == 50L)
                .collect(Collectors.toSet()));
    }

    @Test
    void exceptAllSubtractsOnlyMatchingOccurrences() {
        database.executeQuery("CREATE TABLE ET_D1 (val LONG)", null);
        database.executeQuery("CREATE TABLE ET_D2 (val LONG)", null);
        database.executeQuery("INSERT INTO ET_D1 (val) VALUES (1), (1), (1), (2), (3)", null);
        database.executeQuery("INSERT INTO ET_D2 (val) VALUES (1), (2), (2)", null);

        List<Map<String, Object>> rows = select("SELECT val FROM ET_D1 EXCEPT ALL SELECT val FROM ET_D2");

        assertEquals(3, rows.size());
        assertEquals(2, rows.stream().filter(row -> ((Number) row.get("val")).longValue() == 1L).count());
        assertEquals(0, rows.stream().filter(row -> ((Number) row.get("val")).longValue() == 2L).count());
        assertEquals(1, rows.stream().filter(row -> ((Number) row.get("val")).longValue() == 3L).count());

        List<Map<String, Object>> distinct = select("SELECT val FROM ET_D1 EXCEPT SELECT val FROM ET_D2");
        assertEquals(1, distinct.size());
        assertEquals(3L, ((Number) distinct.get(0).get("val")).longValue());
    }

    private List<Map<String, Object>> select(String sql) {
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows = (List<Map<String, Object>>) database.executeQuery(sql, null);
        return rows;
    }
}
