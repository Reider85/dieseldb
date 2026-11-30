package diesel;

import diesel.cte.CommonTableExpression;
import diesel.cte.CteRegistry;
import diesel.cte.RecursiveCteIterator;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("perf")
class MemoryTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE MEMTREE (id LONG PRIMARY KEY, parent_id LONG)", null);
        Table table = database.getTable("MEMTREE");
        for (long id = 1; id <= 1_000_000; id++) {
            Map<String, Object> row = new HashMap<>();
            row.put("id", id);
            row.put("parent_id", id / 2);
            table.addRow(row);
        }
        database.executeQuery("CREATE INDEX idx_memtree_parent ON MEMTREE(parent_id)", null);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void recursionOverMillionNodesStreamsWithBoundedHeap() {
        String body = "SELECT id, parent_id FROM MEMTREE WHERE id = 1 "
                + "UNION ALL "
                + "SELECT id, parent_id FROM MEMTREE "
                + "WHERE parent_id IN (SELECT id FROM memcte)";
        Function<String, List<Map<String, Object>>> executor = sql -> {
            Object result = database.executeCteTerm(sql);
            @SuppressWarnings("unchecked")
            List<Map<String, Object>> rows = (List<Map<String, Object>>) result;
            return rows;
        };
        CommonTableExpression cte = new CommonTableExpression("memcte", body, database, true, executor);
        CteRegistry registry = new CteRegistry();
        registry.register(cte);
        CteRegistry.push(registry);
        try {
            System.gc();
            long before = usedHeap();
            RecursiveCteIterator iterator = cte.iterator();
            long consumed = 0;
            while (consumed < 4096 && iterator.hasNext()) {
                consumed += iterator.next().size();
            }
            System.gc();
            long delta = usedHeap() - before;

            assertTrue(consumed >= 4096, "only " + consumed + " rows streamed");
            assertTrue(delta < 500L * 1024 * 1024, "heap delta " + delta + " bytes");
            assertTrue(iterator.hasNext(), "iterator must not precompute every iteration");
        } finally {
            CteRegistry.pop();
        }
    }

    private static long usedHeap() {
        Runtime runtime = Runtime.getRuntime();
        return runtime.totalMemory() - runtime.freeMemory();
    }
}
