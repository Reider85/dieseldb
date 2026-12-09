package diesel.executor;

import static org.junit.jupiter.api.Assertions.assertEquals;

import diesel.executor.vectorized.Batch;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

@Tag("query")
class RowBatchAdapterTest {

    @Test
    void roundTripsRowsThroughABatch() {
        List<String> names = List.of("ID", "VAL", "NAME");
        Map<String, Class<?>> types = Map.of("ID", int.class, "VAL", double.class, "NAME", String.class);
        List<Map<String, Object>> rows = List.of(
                row(1, 1.5d, "a"), row(2, null, "b"), row(3, 3.5d, null));

        Batch batch = RowBatchAdapter.toBatch(rows, names, types, rows.size());
        assertEquals(3, batch.rowCount());
        assertEquals(List.of("ID", "VAL", "NAME"), batch.columnNames());
        assertEquals(rows, RowBatchAdapter.toRows(batch));
    }

    @Test
    void splitsRowsIntoFixedSizeBatches() {
        List<String> names = List.of("ID");
        Map<String, Class<?>> types = Map.of("ID", int.class);
        List<Map<String, Object>> rows = List.of(row(1, null, null), row(2, null, null), row(3, null, null));

        List<Batch> batches = RowBatchAdapter.toBatches(rows, names, types, 2);
        assertEquals(2, batches.size());
        assertEquals(2, batches.get(0).rowCount());
        assertEquals(1, batches.get(1).rowCount());
        assertEquals(3, batches.get(1).toRows().get(0).get("ID"));
        assertEquals(3L, batches.stream().mapToLong(Batch::rowCount).sum());
    }

    private static Map<String, Object> row(int id, Double val, String name) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("ID", id);
        row.put("VAL", val);
        row.put("NAME", name);
        return row;
    }
}
