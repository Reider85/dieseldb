package diesel.optimizer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import diesel.Database;
import diesel.Table;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

@Tag("query")
class AdaptiveJoinExecutorTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void choosesHashOnlyBelowThreshold() {
        AdaptiveJoinExecutor.Decision below = AdaptiveJoinExecutor.choose(9_999, 10_000);
        assertEquals(JoinAlgorithm.HASH, below.algorithm());
        assertFalse(below.switchedToNestedLoop());
        assertEquals(9_999, below.buildRows());
        assertEquals(10_000, below.threshold());

        AdaptiveJoinExecutor.Decision at = AdaptiveJoinExecutor.choose(10_000, 10_000);
        assertEquals(JoinAlgorithm.NESTED_LOOP, at.algorithm());
        assertTrue(at.switchedToNestedLoop());
    }

    @Test
    void countsIteratorWithoutCollecting() {
        assertEquals(3, AdaptiveJoinExecutor.countRows(List.of("a", "b", "c").iterator()));
        assertEquals(0, AdaptiveJoinExecutor.countRows(List.of().iterator()));
    }

    @Test
    void countsOnlyVisibleTableRows() {
        database.executeQuery("CREATE TABLE AJ_COUNT (ID INTEGER, VAL INTEGER)", null);
        Table table = database.getTable("AJ_COUNT");
        List<Map<String, Object>> rows = new ArrayList<>(3);
        for (int i = 1; i <= 3; i++) {
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("ID", i);
            row.put("VAL", i);
            rows.add(row);
        }
        table.bulkInsert(rows);
        assertEquals(3, AdaptiveJoinExecutor.countVisibleRows(table));

        database.executeQuery("DELETE FROM AJ_COUNT WHERE ID = 2", null);
        assertEquals(2, AdaptiveJoinExecutor.countVisibleRows(table));
    }
}
