package diesel.executor.vectorized;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

@Tag("query")
class VectorizedGroupByTest {

    @Test
    void groupsStringKeysAcrossBatches() {
        List<Batch> batches = List.of(
                rowBatch(new Object[] { "a", 1 }, new Object[] { "b", 5 }, new Object[] { "a", 3 }),
                rowBatch(new Object[] { "b", null }, new Object[] { "a", null }, new Object[] { "a", 2 }));

        List<Map<String, Object>> rows = group(batches, List.of("G"),
                new VectorizedAggregate.Spec("SUM", "V", "s"),
                new VectorizedAggregate.Spec("COUNT", null, "c"),
                new VectorizedAggregate.Spec("AVG", "V", "avg"));

        assertEquals(2, rows.size());
        Map<String, Object> a = rows.stream().filter(r -> "a".equals(r.get("G"))).findFirst().orElseThrow();
        Map<String, Object> b = rows.stream().filter(r -> "b".equals(r.get("G"))).findFirst().orElseThrow();
        assertEquals(6L, a.get("s"));
        assertEquals(4L, a.get("c"));
        assertEquals(2.0d, a.get("avg"));
        assertEquals(5L, b.get("s"));
        assertEquals(2L, b.get("c"));
        assertEquals(5.0d, b.get("avg"));
    }

    @Test
    void nullGroupKeyFormsItsOwnGroup() {
        List<Batch> batches = List.of(rowBatch(
                new Object[] { null, 1 }, new Object[] { "a", 2 }, new Object[] { null, 3 }));

        List<Map<String, Object>> rows = group(batches, List.of("G"),
                new VectorizedAggregate.Spec("COUNT", null, "c"),
                new VectorizedAggregate.Spec("MIN", "V", "min"));

        assertEquals(2, rows.size());
        Map<String, Object> nullGroup = rows.stream().filter(r -> r.get("G") == null).findFirst().orElseThrow();
        assertEquals(2L, nullGroup.get("c"));
        assertEquals(1, nullGroup.get("min"));
    }

    @Test
    void groupsIntegerKeysAndKeepsMinMaxTypes() {
        Batch batch = new Batch(3, List.of("G", "V"), Map.of("G", int.class, "V", int.class));
        for (int[] value : new int[][] { { 1, 10 }, { 2, 20 }, { 1, 5 } }) {
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("G", value[0]);
            row.put("V", value[1]);
            batch.addRow(row);
        }
        List<Batch> batches = List.of(batch);

        List<Map<String, Object>> rows = group(batches, List.of("G"),
                new VectorizedAggregate.Spec("MIN", "V", "min"),
                new VectorizedAggregate.Spec("MAX", "V", "max"));

        Map<String, Object> groupOne = rows.stream().filter(r -> Integer.valueOf(1).equals(r.get("G")))
                .findFirst().orElseThrow();
        assertEquals(5, groupOne.get("min"));
        assertEquals(10, groupOne.get("max"));
        assertTrue(groupOne.get("min") instanceof Integer);
    }

    private static List<Map<String, Object>> group(List<Batch> batches, List<String> groupColumns,
            VectorizedAggregate.Spec... specs) {
        return new VectorizedGroupBy(groupColumns, List.of(specs)).apply(batches.iterator()).toRows();
    }

    private static Batch rowBatch(Object[]... values) {
        List<String> names = List.of("G", "V");
        Map<String, Class<?>> types = Map.of("G", String.class, "V", int.class);
        Batch batch = new Batch(Math.max(1, values.length), names, types);
        for (Object[] value : values) {
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("G", value[0]);
            row.put("V", value[1]);
            batch.addRow(row);
        }
        return batch;
    }
}
