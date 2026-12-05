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
class BooleanQueryTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        execute("CREATE TABLE FTS_DOCS (ID LONG PRIMARY KEY, BODY STRING)");
        execute("INSERT INTO FTS_DOCS (ID, BODY) VALUES "
                + "(1, 'alpha beta'), (2, 'alpha gamma'), (3, 'beta gamma'), "
                + "(4, 'alpha delta'), (5, 'epsilon')");
        execute("CREATE FTS INDEX ON FTS_DOCS(BODY)");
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
    private List<Long> ids(String sql) {
        List<Map<String, Object>> rows = (List<Map<String, Object>>) database.executeQuery(sql, null);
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
    void ampersandIntersectsPostings() {
        assertEquals(List.of(1L), ids("SELECT ID FROM FTS_DOCS WHERE BODY @@ 'alpha & beta' ORDER BY ID"));
    }

    @Test
    void pipeUnionsPostings() {
        assertEquals(List.of(1L, 2L, 3L, 4L),
                ids("SELECT ID FROM FTS_DOCS WHERE BODY @@ 'alpha | beta' ORDER BY ID"));
    }

    @Test
    void exclamationMarkComplementsPostings() {
        assertEquals(List.of(3L, 5L), ids("SELECT ID FROM FTS_DOCS WHERE BODY @@ '!alpha' ORDER BY ID"));
    }

    @Test
    void matchAgainstUsesImplicitOr() {
        assertEquals(List.of(1L, 2L, 3L, 4L),
                ids("SELECT ID FROM FTS_DOCS WHERE MATCH(BODY) AGAINST('alpha beta') ORDER BY ID"));
        assertEquals(List.of(1L, 2L, 4L),
                ids("SELECT ID FROM FTS_DOCS WHERE MATCH(BODY) AGAINST('alpha') ORDER BY ID"));
    }

    @Test
    void booleanOperatorsCombineLeftToRight() {
        assertEquals(List.of(3L), ids("SELECT ID FROM FTS_DOCS WHERE BODY @@ '(alpha | beta) & !alpha' ORDER BY ID"));
    }

    @Test
    void worksWithoutAnIndex() {
        execute("CREATE TABLE FTS_NOINDEX (ID LONG PRIMARY KEY, BODY STRING)");
        execute("INSERT INTO FTS_NOINDEX (ID, BODY) VALUES (1, 'alpha beta'), (2, 'beta gamma'), (3, 'delta')");
        assertEquals(List.of(1L), ids("SELECT ID FROM FTS_NOINDEX WHERE BODY @@ 'alpha & beta' ORDER BY ID"));
    }
}
