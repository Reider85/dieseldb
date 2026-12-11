package diesel;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import diesel.index.bitmap.BitmapOperations;
import diesel.index.bitmap.BitmapScanExecutor;
import diesel.index.bitmap.CompressedBitmap;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.ResourceLock;

/** Acceptance checks for bitmap → row ids → visible rows (Prompt4 #136). */
@Tag("index")
@ResourceLock(ConfigLoader.BITMAP_SCAN_ENABLED)
class BitmapScanExecutorTest {
    @TempDir
    Path tempDir;

    private Database database;
    private String originalFlag;

    @BeforeEach
    void setUp() {
        originalFlag = System.getProperty(ConfigLoader.BITMAP_SCAN_ENABLED);
        System.setProperty(ConfigLoader.BITMAP_SCAN_ENABLED, "true");
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE BM_SCAN_T (ID INTEGER PRIMARY KEY, STATUS STRING)", null);
        Table table = database.getTable("BM_SCAN_T");
        String[] statuses = {"A", "B", "A", "C", null, "A"};
        List<Map<String, Object>> rows = new ArrayList<>();
        for (int i = 0; i < statuses.length; i++) {
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("ID", i + 1);
            row.put("STATUS", statuses[i]);
            rows.add(row);
        }
        table.bulkInsert(rows);
        database.executeQuery("DELETE FROM BM_SCAN_T WHERE ID = 3", null);
        database.executeQuery("CREATE BITMAP INDEX bm_status ON BM_SCAN_T (STATUS)", null);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
        if (originalFlag == null) {
            System.clearProperty(ConfigLoader.BITMAP_SCAN_ENABLED);
        } else {
            System.setProperty(ConfigLoader.BITMAP_SCAN_ENABLED, originalFlag);
        }
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> select(String sql) {
        return (List<Map<String, Object>>) database.executeQuery(sql, null);
    }

    private static Set<Long> ids(List<Map<String, Object>> rows) {
        return rows.stream().map(row -> ((Number) row.get("ID")).longValue()).collect(Collectors.toSet());
    }

    private CompressedBitmap bitmap(Object key) {
        Table table = database.getTable("BM_SCAN_T");
        BitmapIndexAdapter adapter = (BitmapIndexAdapter) table.getIndex("STATUS");
        return BitmapOperations.valueBitmap(adapter.bitmap(), key, table.getRawRowCount());
    }

    @Test
    void bitmapExpandsToRowIdsAndFetchesVisibleRows() {
        CompressedBitmap bitmap = bitmap("A");
        assertEquals(3, bitmap.cardinality());
        assertArrayEquals(new int[] {0, 2, 5}, BitmapScanExecutor.rowIds(bitmap));

        Table table = database.getTable("BM_SCAN_T");
        List<Map<String, Object>> rows = BitmapScanExecutor.scan(table, bitmap);
        assertEquals(Set.of(1L, 6L), ids(rows), "deleted row 3 must not be returned");
        for (Map<String, Object> row : rows) {
            assertTrue(((Number) row.get("ID")).longValue() == 1L
                    || ((Number) row.get("ID")).longValue() == 6L);
        }
    }

    @Test
    void bitwiseNotProducesComplementAndSqlNotEqualsFiltersNulls() {
        CompressedBitmap notA = BitmapOperations.not(bitmap("A"), 6);
        assertEquals(3, notA.cardinality());
        assertTrue(notA.get(1));
        assertTrue(notA.get(3));
        assertTrue(notA.get(4));
        assertFalse(notA.get(0));
        assertFalse(notA.get(2));

        assertEquals(Set.of(2L, 4L), ids(select("SELECT ID FROM BM_SCAN_T WHERE STATUS != 'A'")));
    }

    @Test
    void nullAndNotNullPredicatesUseTheSeparateNullBitmap() {
        assertEquals(Set.of(5L), ids(select("SELECT ID FROM BM_SCAN_T WHERE STATUS IS NULL")));
        assertEquals(Set.of(1L, 2L, 4L, 6L), ids(select("SELECT ID FROM BM_SCAN_T WHERE STATUS IS NOT NULL")));
    }
}
