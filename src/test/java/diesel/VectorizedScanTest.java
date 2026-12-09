package diesel;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import diesel.executor.vectorized.Batch;
import diesel.executor.vectorized.VectorizedScan;
import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

@Tag("large")
@Isolated
class VectorizedScanTest {

    private static final int ROWS = 1_000_000;
    private static final int BATCH_SIZE = 1024;

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() throws IOException {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE VS_BIG (ID LONG, VAL DOUBLE, NAME STRING)", null);
        Path csv = tempDir.resolve("vs_big.csv");
        try (BufferedWriter writer = Files.newBufferedWriter(csv, StandardCharsets.UTF_8)) {
            writer.write("ID,VAL,NAME\n");
            StringBuilder buffer = new StringBuilder();
            for (int i = 1; i <= ROWS; i++) {
                buffer.append(i).append(',').append(i * 0.5d).append(",n").append(i).append('\n');
                if (buffer.length() > 1 << 16) {
                    writer.write(buffer.toString());
                    buffer.setLength(0);
                }
            }
            writer.write(buffer.toString());
        }
        database.bulkLoadCSV("VS_BIG", csv);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void scansOneMillionRowsIntoColumnarBatches() {
        Table table = database.getTable("VS_BIG");
        assertEquals(ROWS, table.getLiveRowCount());

        VectorizedScan scan = new VectorizedScan(table, BATCH_SIZE);
        assertEquals(BATCH_SIZE, scan.batchSize());
        int batches = 0;
        long rows = 0L;
        long firstId = -1L;
        long lastId = -1L;
        int lastBatchRows = 0;
        boolean firstBatchChecked = false;

        while (scan.hasNext()) {
            Batch batch = scan.nextBatch();
            batches++;
            rows += batch.rowCount();
            lastBatchRows = batch.rowCount();
            if (!firstBatchChecked) {
                assertTrue(batch.isFull());
                assertTrue(batch.longColumn("ID").backingArray() instanceof long[]);
                assertTrue(batch.doubleColumn("VAL").backingArray() instanceof double[]);
                assertTrue(batch.stringColumn("NAME").backingArray() instanceof String[]);
                firstId = batch.longColumn("ID").get(0);
                firstBatchChecked = true;
            } else if (scan.hasNext()) {
                assertTrue(batch.isFull());
            }
            lastId = batch.longColumn("ID").get(batch.rowCount() - 1);
        }

        assertEquals((ROWS + BATCH_SIZE - 1) / BATCH_SIZE, batches);
        assertEquals(ROWS, rows);
        assertEquals(ROWS % BATCH_SIZE, lastBatchRows);
        assertEquals(1L, firstId);
        assertEquals(ROWS, lastId);
        assertFalse(scan.hasNext());
    }
}
