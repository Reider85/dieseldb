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
class PhraseQueryTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        execute("CREATE TABLE PHRASE_DOCS (ID LONG PRIMARY KEY, BODY STRING)");
        execute("INSERT INTO PHRASE_DOCS (ID, BODY) VALUES "
                + "(1, 'alpha beta gamma'), (2, 'beta alpha gamma'), "
                + "(3, 'the alpha beta'), (4, 'alpha gamma beta')");
        execute("CREATE FTS INDEX ON PHRASE_DOCS(BODY)");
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
    void matchesOnlyConsecutiveTokens() {
        assertEquals(List.of(1L, 3L),
                ids("SELECT ID FROM PHRASE_DOCS WHERE BODY @@ '\"alpha beta\"' ORDER BY ID"));
    }

    @Test
    void phraseOrderMatters() {
        assertEquals(List.of(2L),
                ids("SELECT ID FROM PHRASE_DOCS WHERE BODY @@ '\"beta alpha\"' ORDER BY ID"));
        assertEquals(List.of(2L, 4L),
                ids("SELECT ID FROM PHRASE_DOCS WHERE BODY @@ '\"alpha gamma\"' ORDER BY ID"));
    }

    @Test
    void phraseWorksThroughAgainst() {
        assertEquals(List.of(1L, 3L),
                ids("SELECT ID FROM PHRASE_DOCS WHERE MATCH(BODY) AGAINST('\"alpha beta\"') ORDER BY ID"));
    }

    @Test
    void phraseFallsBackWithoutIndex() {
        execute("CREATE TABLE PHRASE_NOINDEX (ID LONG PRIMARY KEY, BODY STRING)");
        execute("INSERT INTO PHRASE_NOINDEX (ID, BODY) VALUES (1, 'alpha beta'), (2, 'beta alpha')");
        assertEquals(List.of(1L),
                ids("SELECT ID FROM PHRASE_NOINDEX WHERE BODY @@ '\"alpha beta\"' ORDER BY ID"));
    }
}
