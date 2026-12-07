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

@Tag("query")
class TableReturnTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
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

    private Object value(Map<String, Object> row, String column) {
        for (Map.Entry<String, Object> entry : row.entrySet()) {
            if (entry.getKey().equalsIgnoreCase(column)) {
                return entry.getValue();
            }
        }
        throw new AssertionError("Column not found: " + column + " in " + row);
    }

    @Test
    void generateSeriesReturnsFiveRows() {
        List<Map<String, Object>> rows = select("SELECT * FROM generate_series(1, 5)");
        assertEquals(5, rows.size());
        for (int i = 0; i < rows.size(); i++) {
            assertEquals(i + 1L, ((Number) rows.get(i).get("generate_series")).longValue());
        }
    }

    @Test
    void generateSeriesWithStepAndAlias() {
        List<Map<String, Object>> rows = select("SELECT g.generate_series FROM generate_series(1, 7, 2) AS g");
        assertEquals(4, rows.size());
        assertEquals(7L, ((Number) rows.get(3).values().iterator().next()).longValue());
    }

    @Test
    void userDefinedTableFunction() {
        execute("CREATE FUNCTION pair(n INT) RETURNS TABLE(x INT, y INT) LANGUAGE SQL AS $$ SELECT n, n + 1 $$");
        List<Map<String, Object>> rows = select("SELECT * FROM pair(3)");
        assertEquals(1, rows.size());
        assertEquals(3, ((Number) value(rows.get(0), "x")).intValue());
        assertEquals(4, ((Number) value(rows.get(0), "y")).intValue());
    }

    @Test
    void tableFunctionUnionAll() {
        execute("CREATE FUNCTION pair(n INT) RETURNS TABLE(x INT, y INT) LANGUAGE SQL AS $$ "
                + "SELECT n, n + 1 UNION ALL SELECT n + 10, n + 11 $$");
        List<Map<String, Object>> rows = select("SELECT * FROM pair(3)");
        assertEquals(2, rows.size());
        assertEquals(13, ((Number) value(rows.get(1), "x")).intValue());
    }

    @Test
    void whereOverTableFunctionColumn() {
        List<Map<String, Object>> rows = select("SELECT * FROM generate_series(1, 5) WHERE generate_series > 3");
        assertEquals(2, rows.size());
    }
}
