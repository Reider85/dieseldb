package diesel.executor.vectorized;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

@Tag("query")
class BatchTest {

    @Test
    void roundTrip1024RowsAcrossTenColumns() {
        Batch batch = tenColumnBatch(1024);
        for (int i = 0; i < 1024; i++) {
            assertTrue(batch.addRow(row(i)));
        }
        assertTrue(batch.isFull());
        assertFalse(batch.addRow(row(1024)));

        List<Map<String, Object>> rows = batch.toRows();
        assertEquals(1024, rows.size());
        for (int i = 0; i < 1024; i++) {
            Map<String, Object> expected = row(i);
            for (Map.Entry<String, Object> entry : expected.entrySet()) {
                assertEquals(entry.getValue(), rows.get(i).get(entry.getKey()),
                        "row " + i + ", column " + entry.getKey());
            }
        }
        assertTrue(batch.column("c0").isNull(5));
        assertNull(rows.get(5).get("C0"));
        assertEquals(1024, batch.intColumn("C0").size());
        assertEquals(1024, batch.longColumn("C1").size());
        assertEquals(1024, batch.doubleColumn("C2").size());
        assertEquals(1024, batch.stringColumn("C3").size());
    }

    @Test
    void resetReusesTheSameContiguousArrays() {
        Batch batch = tenColumnBatch(8);
        Object ints = batch.backingArray("C0");
        Object longs = batch.backingArray("C1");
        Object doubles = batch.backingArray("C2");
        Object strings = batch.backingArray("C3");

        for (int i = 0; i < 3; i++) {
            batch.addRow(row(i));
        }
        assertEquals(3, batch.rowCount());
        batch.reset();
        assertTrue(batch.isEmpty());
        assertEquals(0, batch.intColumn("C0").size());

        assertEquals(ints, batch.backingArray("C0"));
        assertEquals(longs, batch.backingArray("C1"));
        assertEquals(doubles, batch.backingArray("C2"));
        assertEquals(strings, batch.backingArray("C3"));
        assertTrue(batch.addRow(row(42)));
        assertEquals(42, batch.intColumn("C0").get(0));
        assertFalse(batch.column("C0").isNull(0));
    }

    @Test
    void unsupportedColumnTypeIsRejected() {
        assertThrows(IllegalArgumentException.class,
                () -> new Batch(4, List.of("BAD"), Map.of("BAD", BigDecimal.class)));
    }

    private static Batch tenColumnBatch(int capacity) {
        Map<String, Class<?>> types = new LinkedHashMap<>();
        types.put("C0", Integer.class);
        types.put("C1", Long.class);
        types.put("C2", Double.class);
        types.put("C3", String.class);
        types.put("C4", Integer.class);
        types.put("C5", Long.class);
        types.put("C6", Double.class);
        types.put("C7", String.class);
        types.put("C8", Integer.class);
        types.put("C9", Double.class);
        return new Batch(capacity, List.copyOf(types.keySet()), types);
    }

    private static Map<String, Object> row(int i) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("C0", i);
        row.put("C1", i * 10L);
        row.put("C2", i + 0.5d);
        row.put("C3", "v" + i);
        row.put("C4", i + 1);
        row.put("C5", i * 100L);
        row.put("C6", i * 2.0d);
        row.put("C7", "s" + i);
        row.put("C8", i - 1);
        row.put("C9", i / 2.0d);
        if (i % 17 == 5) {
            for (String key : List.copyOf(row.keySet())) {
                row.put(key, null);
            }
        }
        return row;
    }
}
