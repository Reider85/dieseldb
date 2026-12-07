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

@Tag("index")
@Tag("query")
class IndexOnFunctionTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        execute("CREATE FUNCTION lower(a STRING) RETURNS STRING LANGUAGE SQL IMMUTABLE "
                + "AS $$ SELECT LOWER(a) $$");
        execute("CREATE TABLE USERS (ID LONG PRIMARY KEY, EMAIL STRING)");
        execute("INSERT INTO USERS (ID, EMAIL) VALUES (1, 'Alice@Example.COM')");
        execute("INSERT INTO USERS (ID, EMAIL) VALUES (2, 'BOB@Example.com')");
        execute("CREATE INDEX ON USERS (lower(EMAIL))");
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

    private String explain(String sql) {
        return String.valueOf(database.executeQuery("EXPLAIN " + sql, null));
    }

    @Test
    void immutableFunctionExpressionIndexIsUsed() {
        List<Map<String, Object>> rows = select(
                "SELECT ID FROM USERS WHERE lower(EMAIL) = 'alice@example.com'");
        assertEquals(1, rows.size());
        assertEquals(1L, ((Number) rows.get(0).get("ID")).longValue());

        String plan = explain("SELECT ID FROM USERS WHERE lower(EMAIL) = 'alice@example.com'");
        assertTrue(plan.contains("LOWER(EMAIL)"), plan);
        assertTrue(plan.contains("B-tree"), plan);

        String analyzed = String.valueOf(database.executeQuery(
                "EXPLAIN ANALYZE SELECT ID FROM USERS WHERE lower(EMAIL) = 'alice@example.com'", null));
        assertTrue(analyzed.contains("index lookups: 1"), analyzed);
    }

    @Test
    void expressionIndexTracksUpdates() {
        execute("UPDATE USERS SET EMAIL = 'CAROL@Example.COM' WHERE ID = 1");
        List<Map<String, Object>> rows = select(
                "SELECT ID FROM USERS WHERE lower(EMAIL) = 'carol@example.com'");
        assertEquals(1, rows.size());
        assertEquals(1L, ((Number) rows.get(0).get("ID")).longValue());
        assertTrue(select("SELECT ID FROM USERS WHERE lower(EMAIL) = 'alice@example.com'").isEmpty());
    }

    @Test
    void groupedConditionsDoNotBreakAccessPathSelection() {
        List<Map<String, Object>> rows = select(
                "SELECT ID FROM USERS WHERE (ID = 1) AND (EMAIL = 'Alice@Example.COM')");
        assertEquals(1, rows.size());
        assertEquals(1L, ((Number) rows.get(0).get("ID")).longValue());

        String plan = explain(
                "SELECT ID FROM USERS WHERE (lower(EMAIL) = 'alice@example.com')");
        assertTrue(plan.contains("LOWER(EMAIL)"), plan);
        List<Map<String, Object>> groupedRows = select(
                "SELECT ID FROM USERS WHERE (lower(EMAIL) = 'alice@example.com')");
        assertEquals(1, groupedRows.size());
        assertEquals(1L, ((Number) groupedRows.get(0).get("ID")).longValue());
    }

    @Test
    void expressionIndexSurvivesRestart() {
        database.close();
        database = new Database(tempDir.toString());
        String plan = explain("SELECT ID FROM USERS WHERE lower(EMAIL) = 'bob@example.com'");
        assertTrue(plan.contains("LOWER(EMAIL)"), plan);
        List<Map<String, Object>> rows = select(
                "SELECT ID FROM USERS WHERE lower(EMAIL) = 'bob@example.com'");
        assertEquals(1, rows.size());
        assertEquals(2L, ((Number) rows.get(0).get("ID")).longValue());
    }
}
