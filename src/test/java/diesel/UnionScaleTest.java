package diesel;

import diesel.setop.SetOperationExecutor;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("perf")
class UnionScaleTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        SelectQuery.setHashJoinConfigForTest(2_000_000L, 512L);
        database = new Database(tempDir.toString());
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
        SelectQuery.setHashJoinConfigForTest(10_000L, 512L);
    }

    @Test
    void unionDeduplicatesMillionRows() {
        database.executeQuery("CREATE TABLE USTAT (id LONG)", null);
        Table table = database.getTable("USTAT");
        for (long i = 1; i <= 1_000_000L; i++) {
            Map<String, Object> row = new HashMap<>();
            row.put("id", i / 2);
            table.addRow(row);
        }
        long start = System.nanoTime();
        List<Map<String, Object>> rows = select("SELECT /* MAX_ROWS=2000000 */ id FROM USTAT UNION SELECT id FROM USTAT");
        long elapsedMs = (System.nanoTime() - start) / 1_000_000;

        assertEquals(500_001, rows.size());
        assertTrue(elapsedMs < 60_000, "UNION of 1M rows took " + elapsedMs + " ms");
    }

    @Test
    void unionAllMergeProcessesOverOneMillionRowsPerSecond() {
        List<Map<String, Object>> source = new ArrayList<>();
        for (long i = 0; i < 1_000_000L; i++) {
            source.add(Map.of("id", (Object) i));
        }
        Supplier<Iterator<Map<String, Object>>> first = source::iterator;
        Supplier<Iterator<Map<String, Object>>> second = source::iterator;
        SetOperationExecutor executor = new SetOperationExecutor(
                List.of(first, second), List.of(false, false), List.of("id"),
                List.of(), null, null, 3_000_000L);

        long start = System.nanoTime();
        List<Map<String, Object>> rows = executor.execute();
        long elapsedNs = System.nanoTime() - start;

        assertEquals(2_000_000, rows.size());
        double rowsPerSecond = rows.size() * 1_000_000_000.0 / elapsedNs;
        assertTrue(rowsPerSecond >= 1_000_000.0, "UNION ALL merge throughput "
                + (long) rowsPerSecond + " rows/sec");
    }

    private List<Map<String, Object>> select(String sql) {
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows = (List<Map<String, Object>>) database.executeQuery(sql, null);
        return rows;
    }
}
