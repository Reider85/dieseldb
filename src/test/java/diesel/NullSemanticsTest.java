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
class NullSemanticsTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE NS_A (id LONG, val STRING)", null);
        database.executeQuery("CREATE TABLE NS_B (id LONG, val STRING)", null);
        database.executeQuery("INSERT INTO NS_A (id, val) VALUES (1, 'x'), (2, NULL), (3, 'y'), (4, NULL)", null);
        database.executeQuery("INSERT INTO NS_B (id, val) VALUES (10, 'x'), (20, NULL), (30, 'z')", null);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void intersectTreatsNullAsEqualValue() {
        List<Map<String, Object>> rows = select("SELECT val FROM NS_A INTERSECT SELECT val FROM NS_B");

        assertEquals(2, rows.size());
        assertEquals(1, rows.stream().filter(row -> row.get("val") == null).count());
        assertEquals(1, rows.stream().filter(row -> "x".equals(row.get("val"))).count());
    }

    @Test
    void exceptRemovesNullWhenSecondSelectHasNull() {
        List<Map<String, Object>> rows = select("SELECT val FROM NS_A EXCEPT SELECT val FROM NS_B");

        assertEquals(1, rows.size());
        assertEquals("y", rows.get(0).get("val"));
    }

    @Test
    void allVariantsCountNullOccurrences() {
        List<Map<String, Object>> intersectAll =
                select("SELECT val FROM NS_A INTERSECT ALL SELECT val FROM NS_B");
        assertEquals(2, intersectAll.size());
        assertEquals(1, intersectAll.stream().filter(row -> row.get("val") == null).count());

        List<Map<String, Object>> exceptAll =
                select("SELECT val FROM NS_A EXCEPT ALL SELECT val FROM NS_B");
        assertEquals(2, exceptAll.size());
        assertEquals(1, exceptAll.stream().filter(row -> row.get("val") == null).count());
        assertEquals(1, exceptAll.stream().filter(row -> "y".equals(row.get("val"))).count());
    }

    private List<Map<String, Object>> select(String sql) {
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows = (List<Map<String, Object>>) database.executeQuery(sql, null);
        return rows;
    }
}
