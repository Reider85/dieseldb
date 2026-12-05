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
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("query")
class RankingTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        execute("CREATE TABLE FTS_DOCS (ID LONG PRIMARY KEY, BODY STRING)");
        execute("INSERT INTO FTS_DOCS (ID, BODY) VALUES "
                + "(1, 'needle'), (2, 'needle needle needle needle needle'), (3, 'needle needle'), "
                + "(4, 'needle needle needle'), (5, 'hay needle hay'), (6, 'needle hay'), "
                + "(7, 'hay hay hay'), (8, 'needle needle needle needle'), (9, 'hay'), "
                + "(10, 'needle hay hay hay hay')");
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
            result.add(((Number) row.get("ID")).longValue());
        }
        return result;
    }

    @Test
    void ordersByBm25RelevanceDescending() {
        execute("CREATE FTS INDEX ON FTS_DOCS(BODY)");
        List<Map<String, Object>> rows = select("SELECT ID FROM FTS_DOCS "
                + "WHERE MATCH(BODY) AGAINST('needle') ORDER BY relevance DESC, ID");
        assertEquals(List.of(2L, 8L, 4L, 3L, 1L, 6L, 5L, 10L), ids(rows));
    }

    @Test
    void ranksByFrequencyWithoutAnIndex() {
        List<Map<String, Object>> rows = select("SELECT ID FROM FTS_DOCS "
                + "WHERE BODY @@ 'needle' ORDER BY relevance DESC, ID LIMIT 4");
        assertEquals(List.of(2L, 8L, 4L, 3L), ids(rows));
    }

    @Test
    void projectsRelevanceAndHighlightedSnippet() {
        execute("CREATE FTS INDEX ON FTS_DOCS(BODY)");
        List<Map<String, Object>> rows = select("SELECT ID, RELEVANCE AS score, "
                + "SNIPPET(BODY, 'needle', 40) AS snip FROM FTS_DOCS "
                + "WHERE MATCH(BODY) AGAINST('needle') ORDER BY relevance DESC, ID LIMIT 3");
        assertEquals(List.of(2L, 8L, 4L), ids(rows));
        double previous = Double.POSITIVE_INFINITY;
        for (Map<String, Object> row : rows) {
            double score = ((Number) row.get("score")).doubleValue();
            assertTrue(score > 0.0 && score <= previous, "scores must descend: " + row);
            previous = score;
            assertTrue(String.valueOf(row.get("snip")).contains("<b>needle</b>"), row.toString());
        }
    }

    @Test
    void snippetWorksWithoutFtsPredicateAndSupportsNamedMaxLength() {
        List<Map<String, Object>> rows = select("SELECT SNIPPET(BODY, 'needle') AS plain "
                + "FROM FTS_DOCS WHERE ID = 2");
        assertEquals(1, rows.size());
        assertEquals("<b>needle</b> <b>needle</b> <b>needle</b> <b>needle</b> <b>needle</b>",
                rows.get(0).get("plain"));

        rows = select("SELECT SNIPPET(BODY, 'needle', max_length=10) AS short_snip "
                + "FROM FTS_DOCS WHERE ID = 2");
        assertEquals(1, rows.size());
        String snippet = String.valueOf(rows.get(0).get("short_snip"));
        assertTrue(snippet.contains("<b>needle</b>"), snippet);
        assertTrue(snippet.length() < 40, snippet);
    }

    @Test
    void starProjectionDoesNotExposeHiddenComputedKeys() {
        execute("CREATE FTS INDEX ON FTS_DOCS(BODY)");
        List<Map<String, Object>> rows = select("SELECT * FROM FTS_DOCS "
                + "WHERE MATCH(BODY) AGAINST('needle') ORDER BY ID LIMIT 1");
        assertEquals(1, rows.size());
        assertEquals(2, rows.get(0).size());
        assertTrue(rows.get(0).containsKey("ID"));
        assertTrue(rows.get(0).containsKey("BODY"));
    }
}
