package diesel;

import diesel.jsonb.JsonbGinIndex;
import diesel.types.JsonbValue;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("query")
@Isolated
class JsonbIndexTest {

    @TempDir
    Path tempDir;

    private Database database;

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

    private List<Long> ids(String sql) {
        List<Long> result = new ArrayList<>();
        for (Map<String, Object> row : select(sql)) {
            result.add(((Number) row.get("ID")).longValue());
        }
        return result;
    }

    @Test
    void ginLookupOverOneMillionRowsIsUnderTenMilliseconds() {
        JsonbValue needle = JsonbValue.parse("{\"tag\":\"needle\"}");
        JsonbValue hay = JsonbValue.parse("{\"tag\":\"hay\"}");
        JsonbValue rare = JsonbValue.parse("{\"rare\":1}");
        JsonbGinIndex index = new JsonbGinIndex("DOC");
        for (int i = 0; i < 1_000_000; i++) {
            JsonbValue value;
            if (i == 999_999) {
                value = rare;
            } else if (i % 10 == 0) {
                value = needle;
            } else {
                value = hay;
            }
            index.insert(value, i);
        }
        assertEquals(1_000_000, index.indexedRowCount());

        JsonbGinIndex.KeyProbe probe = new JsonbGinIndex.KeyProbe("rare");
        index.search(probe);
        long started = System.nanoTime();
        List<Integer> hits = index.search(probe);
        long elapsedMs = (System.nanoTime() - started) / 1_000_000;

        assertTrue(elapsedMs < 10, "GIN lookup took " + elapsedMs + " ms over 1M rows");
        assertEquals(List.of(999_999), hits);
        assertEquals(100_000, index.search(new JsonbGinIndex.TermProbe("tag=\"needle\"")).size());
    }

    @Test
    void createGinIndexIsVisibleInDdlAndServesQueries() {
        database = new Database(tempDir.toString());
        execute("CREATE TABLE JB_GIN (ID LONG PRIMARY KEY, DOC JSONB)");
        execute("INSERT INTO JB_GIN (ID, DOC) VALUES (1, '{\"tag\":\"x\"}'), (2, '{\"tag\":\"y\"}')");
        Object result = database.executeQuery("CREATE GIN INDEX ON JB_GIN(DOC)", null);
        assertTrue(String.valueOf(result).contains("GIN"), String.valueOf(result));

        assertEquals(List.of(1L), ids("SELECT ID FROM JB_GIN WHERE DOC @> '{\"tag\":\"x\"}'"));
        List<Map<String, Object>> ddl = select("SHOW CREATE INDEXES JB_GIN");
        assertTrue(ddl.stream().map(String::valueOf).anyMatch(text -> text.contains("CREATE GIN INDEX")),
                String.valueOf(ddl));
    }

    @Test
    void ginIndexTracksUpdatesAndDeletes() {
        database = new Database(tempDir.toString());
        execute("CREATE TABLE JB_GIN_DML (ID LONG PRIMARY KEY, DOC JSONB)");
        execute("INSERT INTO JB_GIN_DML (ID, DOC) VALUES (1, '{\"tag\":\"x\"}')");
        execute("CREATE GIN INDEX ON JB_GIN_DML(DOC)");
        assertEquals(List.of(1L), ids("SELECT ID FROM JB_GIN_DML WHERE DOC ? 'tag'"));

        execute("UPDATE JB_GIN_DML SET DOC = '{\"other\":1}' WHERE ID = 1");
        assertTrue(ids("SELECT ID FROM JB_GIN_DML WHERE DOC ? 'tag'").isEmpty());
        assertEquals(List.of(1L), ids("SELECT ID FROM JB_GIN_DML WHERE DOC ? 'other'"));

        execute("DELETE FROM JB_GIN_DML WHERE ID = 1");
        assertTrue(ids("SELECT ID FROM JB_GIN_DML WHERE DOC ? 'other'").isEmpty());
    }
}
