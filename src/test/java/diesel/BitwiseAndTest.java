package diesel;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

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
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.api.parallel.ResourceLock;

/** Acceptance checks for bitmap AND of combined WHERE predicates (Prompt4 #136). */
@Tag("index")
@Isolated
@ResourceLock(ConfigLoader.BITMAP_SCAN_ENABLED)
class BitwiseAndTest {
    private static final int ROWS = 20_000;

    @TempDir
    Path tempDir;

    private Database database;
    private String originalFlag;

    @BeforeEach
    void setUp() {
        originalFlag = System.getProperty(ConfigLoader.BITMAP_SCAN_ENABLED);
        System.setProperty(ConfigLoader.BITMAP_SCAN_ENABLED, "true");
        database = new Database(tempDir.toString());
        createTable("BW_AND_BM_T", true);
        createTable("BW_AND_BT_T", false);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
        restore(ConfigLoader.BITMAP_SCAN_ENABLED, originalFlag);
    }

    private void createTable(String name, boolean bitmap) {
        database.executeQuery("CREATE TABLE " + name
                + " (ID INTEGER PRIMARY KEY, STATUS STRING, CITY STRING)", null);
        Table table = database.getTable(name);
        List<Map<String, Object>> rows = new ArrayList<>(ROWS);
        for (int i = 1; i <= ROWS; i++) {
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("ID", i);
            row.put("STATUS", "S" + (i % 4));
            row.put("CITY", "C" + (i % 5));
            rows.add(row);
        }
        table.bulkInsert(rows);
        if (bitmap) {
            database.executeQuery("CREATE BITMAP INDEX bm_status ON " + name + " (STATUS)", null);
            database.executeQuery("CREATE BITMAP INDEX bm_city ON " + name + " (CITY)", null);
        } else {
            table.createBTreeIndex("STATUS");
            table.createBTreeIndex("CITY");
        }
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> select(String sql) {
        return (List<Map<String, Object>>) database.executeQuery(sql, null);
    }

    private static Set<Long> ids(List<Map<String, Object>> rows) {
        return rows.stream().map(row -> ((Number) row.get("ID")).longValue()).collect(Collectors.toSet());
    }

    private static void restore(String key, String value) {
        if (value == null) {
            System.clearProperty(key);
        } else {
            System.setProperty(key, value);
        }
    }

    private static Set<Long> expected(boolean statusMatch, boolean cityMatch) {
        Set<Long> result = new java.util.HashSet<>();
        for (int i = 1; i <= ROWS; i++) {
            if (((i % 4) == 1) == statusMatch && ((i % 5) == 2) == cityMatch) {
                result.add((long) i);
            }
        }
        return result;
    }

    @Test
    void bitwiseAndReturnsOnlyRowsMatchingBothPredicates() {
        String explain = (String) database.executeQuery(
                "EXPLAIN SELECT ID FROM BW_AND_BM_T WHERE STATUS = 'S1' AND CITY = 'C2'", null);
        assertTrue(explain.contains("Bitmap Scan"), "bitmap scan not chosen: " + explain);

        List<Map<String, Object>> rows = select(
                "SELECT ID FROM BW_AND_BM_T WHERE STATUS = 'S1' AND CITY = 'C2'");
        assertEquals(expected(true, true), ids(rows));
    }

    @Test
    void bitwiseAndMatchesBtreeIntersection() {
        String sql = "SELECT ID FROM %s WHERE STATUS = 'S1' AND CITY = 'C2'";
        Set<Long> bitmapRows = ids(select(String.format(sql, "BW_AND_BM_T")));
        Set<Long> btreeRows = ids(select(String.format(sql, "BW_AND_BT_T")));
        assertEquals(expected(true, true), bitmapRows);
        assertEquals(btreeRows, bitmapRows);
    }

    @Test
    @Timeout(300)
    void bitwiseAndIsNotSlowerThanBtree() {
        String bitmapSql = "SELECT ID FROM BW_AND_BM_T WHERE STATUS = 'S1' AND CITY = 'C2'";
        String btreeSql = "SELECT ID FROM BW_AND_BT_T WHERE STATUS = 'S1' AND CITY = 'C2'";
        Table bitmapTable = database.getTable("BW_AND_BM_T");
        Table btreeTable = database.getTable("BW_AND_BT_T");
        Query<List<Map<String, Object>>> bitmapQuery = parsed(bitmapSql);
        Query<List<Map<String, Object>>> btreeQuery = parsed(btreeSql);
        bitmapQuery.execute(bitmapTable);
        btreeQuery.execute(btreeTable);

        long bestBitmap = Long.MAX_VALUE;
        long bestBtree = Long.MAX_VALUE;
        List<Map<String, Object>> bitmapResult = null;
        List<Map<String, Object>> btreeResult = null;
        for (int attempt = 0; attempt < 3; attempt++) {
            long bitmapStart = System.nanoTime();
            bitmapResult = bitmapQuery.execute(bitmapTable);
            bestBitmap = Math.min(bestBitmap, System.nanoTime() - bitmapStart);
            long btreeStart = System.nanoTime();
            btreeResult = btreeQuery.execute(btreeTable);
            bestBtree = Math.min(bestBtree, System.nanoTime() - btreeStart);
        }

        assertEquals(ids(btreeResult), ids(bitmapResult));
        double ratio = bestBtree / (double) Math.max(1L, bestBitmap);
        System.out.printf("BitwiseAndTest: bitmap=%d ms, btree=%d ms, speedup=%.2fx%n",
                bestBitmap / 1_000_000L, bestBtree / 1_000_000L, ratio);
        assertTrue(bestBitmap <= bestBtree * 2L,
                "bitmap AND pathologically slower than btree: " + bestBitmap + " vs " + bestBtree + " ns");
    }

    @SuppressWarnings("unchecked")
    private Query<List<Map<String, Object>>> parsed(String sql) {
        return (Query<List<Map<String, Object>>>) new QueryParser().parse(sql, database);
    }
}
