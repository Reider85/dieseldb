package diesel;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import diesel.index.bitmap.BitmapOperations;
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

/** Acceptance checks for bitmap OR as a union of row ids (Prompt4 #136). */
@Tag("index")
@ResourceLock(ConfigLoader.BITMAP_SCAN_ENABLED)
class BitwiseOrTest {
    private static final int ROWS = 2_000;

    @TempDir
    Path tempDir;

    private Database database;
    private String originalFlag;

    @BeforeEach
    void setUp() {
        originalFlag = System.getProperty(ConfigLoader.BITMAP_SCAN_ENABLED);
        System.setProperty(ConfigLoader.BITMAP_SCAN_ENABLED, "true");
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE BW_OR_T (ID INTEGER PRIMARY KEY, STATUS STRING, CITY STRING)", null);
        Table table = database.getTable("BW_OR_T");
        List<Map<String, Object>> rows = new ArrayList<>(ROWS);
        for (int i = 1; i <= ROWS; i++) {
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("ID", i);
            row.put("STATUS", "S" + (i % 4));
            row.put("CITY", "C" + (i % 5));
            rows.add(row);
        }
        table.bulkInsert(rows);
        database.executeQuery("CREATE BITMAP INDEX bm_status ON BW_OR_T (STATUS)", null);
        database.executeQuery("CREATE BITMAP INDEX bm_city ON BW_OR_T (CITY)", null);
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

    @Test
    void bitwiseOrUnionsRowsFromTheSameColumn() {
        List<Map<String, Object>> rows = select(
                "SELECT ID FROM BW_OR_T WHERE STATUS = 'S1' OR STATUS = 'S3'");
        Set<Long> expected = new java.util.HashSet<>();
        for (int i = 1; i <= ROWS; i++) {
            if ((i % 4) == 1 || (i % 4) == 3) {
                expected.add((long) i);
            }
        }
        assertEquals(expected, ids(rows));
    }

    @Test
    void bitwiseOrUnionsRowsAcrossColumns() {
        List<Map<String, Object>> rows = select(
                "SELECT ID FROM BW_OR_T WHERE STATUS = 'S1' OR CITY = 'C2'");
        Set<Long> expected = new java.util.HashSet<>();
        for (int i = 1; i <= ROWS; i++) {
            if ((i % 4) == 1 || (i % 5) == 2) {
                expected.add((long) i);
            }
        }
        assertEquals(expected, ids(rows));
    }

    @Test
    void bitmapOrReturnsTheUnionOfBothValueBitmaps() {
        Table table = database.getTable("BW_OR_T");
        BitmapIndexAdapter adapter = (BitmapIndexAdapter) table.getIndex("STATUS");
        int rowCount = table.getRawRowCount();
        CompressedBitmap first = BitmapOperations.valueBitmap(adapter.bitmap(), "S1", rowCount);
        CompressedBitmap second = BitmapOperations.valueBitmap(adapter.bitmap(), "S3", rowCount);
        CompressedBitmap union = BitmapOperations.or(first, second);

        assertEquals(first.cardinality() + second.cardinality(), union.cardinality());
        assertEquals(ROWS / 2, union.cardinality());
        assertTrue(union.get(0));
        assertTrue(union.get(2));
        assertEquals(ids(select("SELECT ID FROM BW_OR_T WHERE STATUS = 'S1' OR STATUS = 'S3'")).size(),
                union.cardinality());
    }
}
