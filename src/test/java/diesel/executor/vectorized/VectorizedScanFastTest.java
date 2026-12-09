package diesel.executor.vectorized;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import diesel.ConfigLoader;
import diesel.Database;
import diesel.Table;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

@Tag("query")
class VectorizedScanFastTest {

    @TempDir
    Path tempDir;

    private Database database;
    private Table table;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE VSFAST (ID INTEGER, VAL DOUBLE, NAME STRING)", null);
        table = database.getTable("VSFAST");
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void scans2500RowsIntoBatchesAndSkipsDeletedRows() {
        List<Map<String, Object>> rows = new ArrayList<>(2500);
        for (int i = 1; i <= 2500; i++) {
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("ID", i);
            row.put("VAL", i == 7 ? null : i + 0.25d);
            row.put("NAME", "n" + i);
            rows.add(row);
        }
        table.bulkInsert(rows);
        database.executeQuery("DELETE FROM VSFAST WHERE ID = 3", null);

        VectorizedScan scan = new VectorizedScan(table, 1024);
        Batch first = scan.nextBatch();
        Batch second = scan.nextBatch();
        Batch last = scan.nextBatch();
        assertEquals(1024, first.rowCount());
        assertEquals(1024, second.rowCount());
        assertEquals(451, last.rowCount());
        assertFalse(scan.hasNext());

        List<Object> ids = new ArrayList<>(2499);
        for (Batch batch : List.of(first, second, last)) {
            for (int i = 0; i < batch.rowCount(); i++) {
                ids.add(batch.intColumn("ID").get(i));
            }
        }
        assertEquals(2499, ids.size());
        assertFalse(ids.contains(3));
        assertEquals(1, ids.get(0));
        assertEquals(2500, ids.get(ids.size() - 1));
        assertTrue(first.doubleColumn("VAL").isNull(5));
        assertEquals(6.25d, first.doubleColumn("VAL").get(4));
    }

    @Test
    void emptyTableHasNoBatches() {
        VectorizedScan scan = new VectorizedScan(table);
        assertFalse(scan.hasNext());
        assertThrows(NoSuchElementException.class, scan::nextBatch);
    }

    @Test
    void defaultBatchSizeComesFromConfig() {
        assertEquals(ConfigLoader.getExecutorBatchSize(), new VectorizedScan(table).batchSize());
        assertEquals(1024, ConfigLoader.DEFAULT_EXECUTOR_BATCH_SIZE);
    }
}
