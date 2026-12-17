package diesel;

import diesel.bulk.BulkFileReader;
import diesel.bulk.CsvBulkReader;

import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Prompt 4 #155: the BULK INSERT file reader streams instead of materialising
 * the input. The row mirror of a 10M-row SQL table would dominate the heap by
 * itself, so this test exercises the same reader/loop shape as BulkLoader with
 * a counting sink and verifies bounded memory over the whole file.
 */
@Tag("large")
@Isolated
class BulkStreamingTest {
    private static final int ROWS = 10_000_000;

    @TempDir
    Path tempDir;

    @Test
    void tenMillionRowsAreReadWithBoundedHeap() throws IOException {
        Path csv = tempDir.resolve("ten-million.csv");
        try (BufferedWriter w = Files.newBufferedWriter(csv, StandardCharsets.UTF_8)) {
            w.write("ID\n");
            StringBuilder batch = new StringBuilder();
            for (int i = 0; i < ROWS; i++) {
                batch.append(i).append('\n');
                if (batch.length() > 1 << 16) {
                    w.write(batch.toString());
                    batch.setLength(0);
                }
            }
            w.write(batch.toString());
        }

        System.gc();
        long before = usedHeap();
        long count = 0;
        try (BulkFileReader reader = new CsvBulkReader(csv, ',')) {
            while (reader.hasNext()) {
                reader.next();
                count++;
            }
        }
        long delta = usedHeap() - before;
        assertEquals(ROWS, count);
        assertTrue(delta < 500L * 1024 * 1024,
                "streaming 10M rows used " + (delta / (1024 * 1024)) + " MB of heap");
    }

    private static long usedHeap() {
        Runtime runtime = Runtime.getRuntime();
        return runtime.totalMemory() - runtime.freeMemory();
    }
}
