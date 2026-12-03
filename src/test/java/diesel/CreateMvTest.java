package diesel;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

// 1M-row materialized view: needs the large profile's 4g heap. Running it in
// core (2g, 2 forks, parallel classes) OOMs while serializing the view table.
@Tag("large")
@Isolated
class CreateMvTest {

    private static final int ROWS = 1_000_000;

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() throws IOException {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE MV_BIG_SRC (id LONG, val LONG)", null);
        Path csv = tempDir.resolve("mv_big_src.csv");
        try (BufferedWriter writer = Files.newBufferedWriter(csv, StandardCharsets.UTF_8)) {
            writer.write("id,val\n");
            StringBuilder batch = new StringBuilder();
            for (int i = 1; i <= ROWS; i++) {
                batch.append(i).append(',').append(i * 10L).append('\n');
                if (batch.length() > 1 << 16) {
                    writer.write(batch.toString());
                    batch.setLength(0);
                }
            }
            writer.write(batch.toString());
        }
        database.bulkLoadCSV("MV_BIG_SRC", csv);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void createOverOneMillionRowsIsFastAndMaterialized() {
        long start = System.nanoTime();
        database.executeQuery("CREATE MATERIALIZED VIEW MV_BIG AS SELECT id, val FROM MV_BIG_SRC", null);
        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);

        assertTrue(elapsedMs < 30_000, "CREATE MATERIALIZED VIEW took " + elapsedMs + " ms on 1M rows");
        assertEquals(ROWS, database.getTable("MV_BIG").getLiveRowCount());
        assertTrue(database.getCatalog().getTableSchema("MV_BIG").isMaterializedView());
        List<Map<String, Object>> rows = select("SELECT id, val FROM MV_BIG WHERE id = 999999");
        assertEquals(1, rows.size());
        assertEquals(9_999_990L, ((Number) rows.get(0).get("val")).longValue());
    }

    private List<Map<String, Object>> select(String sql) {
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows = (List<Map<String, Object>>) database.executeQuery(sql, null);
        return rows;
    }
}
