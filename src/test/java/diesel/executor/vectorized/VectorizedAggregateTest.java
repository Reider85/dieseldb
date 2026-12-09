package diesel.executor.vectorized;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

@Tag("query")
class VectorizedAggregateTest {

    @Test
    void computesAllFiveAggregatesOnOneBatch() {
        Batch batch = intBatch("V", 1, 2, 3, 4, 5, 6, 7, 8, 9, 10);
        Map<String, Object> row = aggregate(batch, "SUM", "AVG", "COUNT", "MIN", "MAX").get(0);

        assertEquals(55L, row.get("SUM"));
        assertEquals(5.5d, row.get("AVG"));
        assertEquals(10L, row.get("COUNT"));
        assertEquals(1, row.get("MIN"));
        assertEquals(10, row.get("MAX"));
    }

    @Test
    void nullsAreSkipped() {
        Batch batch = intBatch("V", 1, null, 3);
        Map<String, Object> row = aggregate(batch, "SUM", "AVG", "COUNT", "MIN", "MAX").get(0);

        assertEquals(4L, row.get("SUM"));
        assertEquals(2.0d, row.get("AVG"));
        assertEquals(2L, row.get("COUNT"));
        assertEquals(1, row.get("MIN"));
        assertEquals(3, row.get("MAX"));
    }

    @Test
    void emptyInputYieldsNullExceptCount() {
        Batch batch = intBatch("V");
        Map<String, Object> row = aggregate(batch, "SUM", "AVG", "COUNT", "MIN", "MAX").get(0);

        assertNull(row.get("SUM"));
        assertNull(row.get("AVG"));
        assertEquals(0L, row.get("COUNT"));
        assertNull(row.get("MIN"));
        assertNull(row.get("MAX"));
    }

    @Test
    void streamsAcrossBatchesAndHonoursCountStar() {
        List<Batch> batches = List.of(intBatch("V", 1, 2, 3, 4), intBatch("V", 5, 6), intBatch("V", 7, 8));
        Map<String, Object> row = aggregate(batches.iterator(),
                new VectorizedAggregate.Spec("SUM", "V", "SUM"),
                new VectorizedAggregate.Spec("COUNT", null, "COUNT")).get(0);

        assertEquals(36L, row.get("SUM"));
        assertEquals(8L, row.get("COUNT"));
    }

    @Test
    void doubleColumnsUseDoubleKernels() {
        Batch batch = new Batch(3, List.of("V"), Map.of("V", double.class));
        for (double value : new double[] { 0.5d, 1.5d, 2.0d }) {
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("V", value);
            batch.addRow(row);
        }
        Map<String, Object> row = aggregate(batch, "SUM", "AVG", "MIN", "MAX").get(0);

        assertEquals(4.0d, row.get("SUM"));
        assertEquals(4.0d / 3, (Double) row.get("AVG"), 1e-9);
        assertEquals(0.5d, row.get("MIN"));
        assertEquals(2.0d, row.get("MAX"));
    }

    private static List<Map<String, Object>> aggregate(Batch batch, String... functions) {
        List<VectorizedAggregate.Spec> specs = new ArrayList<>();
        for (String function : functions) {
            specs.add(new VectorizedAggregate.Spec(function, "V", function));
        }
        return new VectorizedAggregate(specs).apply(batch).toRows();
    }

    private static List<Map<String, Object>> aggregate(java.util.Iterator<Batch> batches,
            VectorizedAggregate.Spec... specs) {
        return new VectorizedAggregate(List.of(specs)).apply(batches).toRows();
    }

    private static Batch intBatch(String name, Integer... values) {
        Batch batch = new Batch(Math.max(1, values.length), List.of(name), Map.of(name, int.class));
        for (Integer value : values) {
            Map<String, Object> row = new LinkedHashMap<>();
            row.put(name, value);
            batch.addRow(row);
        }
        return batch;
    }
}
