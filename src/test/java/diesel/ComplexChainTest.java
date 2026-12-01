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
class ComplexChainTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        for (String table : List.of("CC_A", "CC_B", "CC_C", "CC_D", "CC_E")) {
            database.executeQuery("CREATE TABLE " + table + " (id LONG PRIMARY KEY)", null);
        }
        insert("CC_A", 1, 2, 3);
        insert("CC_B", 3, 4, 5);
        insert("CC_C", 3, 5, 6);
        insert("CC_D", 2, 3);
        insert("CC_E", 7, 8);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void fiveBranchMixedChainHonorsPrecedence() {
        List<Map<String, Object>> rows = select("SELECT id FROM CC_A UNION ALL "
                + "SELECT id FROM CC_B INTERSECT SELECT id FROM CC_C "
                + "EXCEPT SELECT id FROM CC_D UNION SELECT id FROM CC_E");

        assertEquals(4, rows.size());
        assertEquals(Set.of(1L, 5L, 7L, 8L), toSet(rows));
        assertEquals(List.of(1L, 5L, 7L, 8L), ids(select("SELECT id FROM CC_A UNION ALL "
                + "SELECT id FROM CC_B INTERSECT SELECT id FROM CC_C "
                + "EXCEPT SELECT id FROM CC_D UNION SELECT id FROM CC_E ORDER BY id")));
    }

    @Test
    void fiveBranchAllMixedChainKeepsMultisetCounts() {
        List<Map<String, Object>> rows = select("SELECT id FROM CC_A UNION ALL "
                + "SELECT id FROM CC_B INTERSECT ALL SELECT id FROM CC_C "
                + "EXCEPT ALL SELECT id FROM CC_D UNION ALL SELECT id FROM CC_E");

        assertEquals(5, rows.size());
        assertEquals(Set.of(1L, 3L, 5L, 7L, 8L), toSet(rows));
        assertEquals(List.of(1L, 3L, 5L, 7L, 8L), ids(select("SELECT id FROM CC_A UNION ALL "
                + "SELECT id FROM CC_B INTERSECT ALL SELECT id FROM CC_C "
                + "EXCEPT ALL SELECT id FROM CC_D UNION ALL SELECT id FROM CC_E ORDER BY id")));
    }

    private void insert(String table, int... ids) {
        StringBuilder sql = new StringBuilder("INSERT INTO ").append(table).append(" (id) VALUES ");
        for (int i = 0; i < ids.length; i++) {
            if (i > 0) {
                sql.append(", ");
            }
            sql.append('(').append(ids[i]).append(')');
        }
        database.executeQuery(sql.toString(), null);
    }

    private Set<Long> toSet(List<Map<String, Object>> rows) {
        return rows.stream()
                .map(row -> ((Number) row.get("id")).longValue())
                .collect(Collectors.toSet());
    }

    private List<Long> ids(List<Map<String, Object>> rows) {
        return rows.stream()
                .map(row -> ((Number) row.get("id")).longValue())
                .collect(Collectors.toList());
    }

    private List<Map<String, Object>> select(String sql) {
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows = (List<Map<String, Object>>) database.executeQuery(sql, null);
        return rows;
    }
}
