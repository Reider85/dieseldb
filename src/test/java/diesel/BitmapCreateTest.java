package diesel;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Acceptance checks for CREATE BITMAP INDEX (Prompt4 #135, step 1/3). */
@Tag("index")
class BitmapCreateTest {
    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        createTable();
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

    private void createTable() {
        database.executeQuery("CREATE TABLE BM_T (ID LONG PRIMARY KEY, STATUS STRING, CITY STRING)", null);
        addRow(1L, "ACTIVE", "MSK");
        addRow(2L, "INACTIVE", "SPB");
        addRow(3L, "ACTIVE", "MSK");
        addRow(4L, "ACTIVE", null);
    }

    private void addRow(long id, String status, String city) {
        Map<String, Object> row = new HashMap<>();
        row.put("ID", id);
        row.put("STATUS", status);
        row.put("CITY", city);
        database.getTable("BM_T").addRow(row);
    }

    @Test
    void createBitmapIndexCreatesRegisteredIndex() {
        Object result = database.executeQuery("CREATE BITMAP INDEX status_idx ON BM_T (STATUS)", null);
        assertEquals("Bitmap index created successfully on BM_T.STATUS", result);

        Table table = database.getTable("BM_T");
        Index index = table.getIndex("STATUS");
        assertInstanceOf(BitmapIndexAdapter.class, index);
        assertTrue(table.getIndexDefinitions().get("STATUS").startsWith(ErrorMessages.INDEX_BITMAP));
    }

    @Test
    void bitmapIndexDdlIsReportedByShowCreateIndexes() {
        database.executeQuery("CREATE BITMAP INDEX status_idx ON BM_T (STATUS)", null);
        List<Map<String, Object>> ddl = select("SHOW CREATE INDEXES BM_T");
        assertTrue(ddl.stream().anyMatch(row -> "CREATE BITMAP INDEX STATUS_IDX ON BM_T (STATUS)"
                .equals(row.get("create_index"))), "bitmap DDL missing: " + ddl);
    }

    @Test
    void bitmapIndexSurvivesRestart() {
        database.executeQuery("CREATE BITMAP INDEX status_idx ON BM_T (STATUS)", null);
        database.close();
        database = new Database(tempDir.toString());

        Table table = database.getTable("BM_T");
        Index index = table.getIndex("STATUS");
        assertInstanceOf(BitmapIndexAdapter.class, index);
        assertEquals(List.of(0, 2, 3), ((BitmapIndexAdapter) index).bitmap().search("ACTIVE"));
        assertEquals(List.of(1), ((BitmapIndexAdapter) index).bitmap().search("INACTIVE"));
    }

    @Test
    void equalitySelectReturnsTheIndexedRows() {
        database.executeQuery("CREATE BITMAP INDEX status_idx ON BM_T (STATUS)", null);
        List<Map<String, Object>> rows = select("SELECT ID FROM BM_T WHERE STATUS = 'ACTIVE'");
        assertEquals(3, rows.size());
        assertEquals(java.util.Set.of(1L, 3L, 4L), rows.stream()
                .map(row -> ((Number) row.get("ID")).longValue())
                .collect(java.util.stream.Collectors.toSet()));
    }
}
