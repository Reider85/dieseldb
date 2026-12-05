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
class MatchQueryTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        execute("CREATE TABLE FTS_MATCH (ID LONG PRIMARY KEY, BODY STRING)");
        execute("INSERT INTO FTS_MATCH (ID, BODY) VALUES "
                + "(1, 'alpha beta'), (2, 'alpha gamma'), (3, 'beta delta'), (4, 'alpha epsilon')");
        execute("CREATE FTS INDEX ON FTS_MATCH(BODY)");
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    private void execute(String sql) {
        database.executeQuery(sql, null);
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> select(String sql) {
        return (List<Map<String, Object>>) database.executeQuery(sql, null);
    }

    private static List<Long> ids(List<Map<String, Object>> rows) {
        List<Long> result = new ArrayList<>();
        for (Map<String, Object> row : rows) {
            for (Map.Entry<String, Object> entry : row.entrySet()) {
                if (entry.getKey().equalsIgnoreCase("ID")) {
                    result.add(((Number) entry.getValue()).longValue());
                }
            }
        }
        return result;
    }

    @Test
    void supportsProjectionOrderByAndLimit() {
        List<Map<String, Object>> rows = select("SELECT BODY FROM FTS_MATCH "
                + "WHERE MATCH(BODY) AGAINST('alpha | beta') ORDER BY ID DESC LIMIT 2");
        assertEquals(2, rows.size());
        assertEquals("alpha epsilon", String.valueOf(rows.get(0).get("BODY")));
        assertEquals("beta delta", String.valueOf(rows.get(1).get("BODY")));
    }

    @Test
    void acceptsQualifiedColumnsAndLowercaseKeywords() {
        assertEquals(List.of(1L, 2L, 4L), ids(select("SELECT ID FROM FTS_MATCH f "
                + "WHERE match(f.BODY) against('alpha') ORDER BY ID")));
        assertEquals(List.of(1L), ids(select("SELECT ID FROM FTS_MATCH f "
                + "WHERE f.body @@ 'alpha & beta' ORDER BY ID")));
    }

    @Test
    void combinesWithRegularWhereConditions() {
        assertEquals(List.of(2L, 4L), ids(select("SELECT ID FROM FTS_MATCH "
                + "WHERE BODY @@ 'alpha' AND ID > 1 ORDER BY ID")));
    }

    @Test
    void returnsEmptyResultForNoMatches() {
        assertEquals(List.of(), ids(select("SELECT ID FROM FTS_MATCH WHERE BODY @@ 'missing'")));
    }
}
