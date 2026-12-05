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
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("query")
class ArrayContainsTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE ARR_CONTAINS (ID LONG PRIMARY KEY, VALS INTEGER[])", null);
        StringBuilder insert = new StringBuilder("INSERT INTO ARR_CONTAINS (ID, VALS) VALUES ");
        for (int i = 0; i < 100; i++) {
            if (i > 0) {
                insert.append(',');
            }
            insert.append('(').append(i + 1).append(", '{").append(i).append(',').append(i + 1)
                    .append(',').append(i + 2).append("}'::INTEGER[])");
        }
        database.executeQuery(insert.toString(), null);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> select(String sql) {
        return (List<Map<String, Object>>) database.executeQuery(sql, null);
    }

    @Test
    void containsMatchesRowsWithAllElements() {
        List<Map<String, Object>> rows = select(
                "SELECT ID FROM ARR_CONTAINS WHERE VALS @> '{10,11}' ORDER BY ID");
        assertEquals(List.of(10L, 11L), ids(rows));
    }

    @Test
    void containsWorksWithGinIndex() {
        database.executeQuery("CREATE GIN INDEX ON ARR_CONTAINS (VALS)", null);
        List<Map<String, Object>> rows = select(
                "SELECT ID FROM ARR_CONTAINS WHERE VALS @> '{50,51}' ORDER BY ID");
        assertEquals(List.of(50L, 51L), ids(rows));
    }

    @Test
    void ginIndexSurvivesRestart() {
        database.executeQuery("CREATE GIN INDEX ON ARR_CONTAINS (VALS)", null);
        database.close();
        database = new Database(tempDir.toString());
        List<Map<String, Object>> rows = select(
                "SELECT ID FROM ARR_CONTAINS WHERE VALS @> '{70,71}' ORDER BY ID");
        assertEquals(List.of(70L, 71L), ids(rows));
        assertTrue(rows.size() == 2);
    }

    private static List<Long> ids(List<Map<String, Object>> rows) {
        return rows.stream().map(row -> ((Number) row.get("ID")).longValue()).toList();
    }
}
