package diesel.executor.vectorized;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

@Tag("query")
class VectorizedFilterTest {

    private static final int ROWS = 1024;

    @Test
    void filters1024RowsAndCompactsThem() {
        Batch batch = batch();
        VectorizedFilter filter = new VectorizedFilter(
                VectorizedExpression.greaterThan(VectorizedExpression.column("ID"), 5));

        Batch filtered = filter.apply(batch);

        assertEquals(ROWS - 6, filtered.rowCount());
        assertEquals(ROWS, filtered.capacity());
        assertEquals(List.of("ID", "NAME"), filtered.columnNames());
        for (int row = 0; row < filtered.rowCount(); row++) {
            int expectedId = row + 6;
            assertEquals(expectedId, filtered.intColumn("ID").get(row));
            assertEquals("v" + expectedId, filtered.stringColumn("NAME").get(row));
        }
        assertEquals(ROWS, batch.rowCount());
    }

    @Test
    void dropsNullOperands() {
        Batch batch = batch();
        batch.reset();
        Map<String, Object> nullRow = new LinkedHashMap<>();
        nullRow.put("ID", null);
        nullRow.put("NAME", "null-name");
        batch.addRow(nullRow);
        Map<String, Object> match = new LinkedHashMap<>();
        match.put("ID", 42);
        match.put("NAME", "kept");
        batch.addRow(match);

        Batch filtered = new VectorizedFilter(
                VectorizedExpression.greaterThan(VectorizedExpression.column("ID"), 0)).apply(batch);

        assertEquals(1, filtered.rowCount());
        assertEquals(42, filtered.intColumn("ID").get(0));
        assertEquals("kept", filtered.stringColumn("NAME").get(0));
    }

    @Test
    void allPassAllRejectAndEmptyBatches() {
        Batch batch = batch();
        VectorizedFilter all = new VectorizedFilter(
                VectorizedExpression.greaterThan(VectorizedExpression.column("ID"), -1));
        VectorizedFilter none = new VectorizedFilter(
                VectorizedExpression.greaterThan(VectorizedExpression.column("ID"), 10000));

        assertEquals(ROWS, all.apply(batch).rowCount());
        assertEquals(0, none.apply(batch).rowCount());
        Batch empty = new Batch(16, List.of("ID"), Map.of("ID", Integer.class));
        assertEquals(0, all.apply(empty).rowCount());
    }

    @Test
    void combinedAndPredicateKeepsOnlyMatchingRows() {
        Batch batch = batch();
        VectorizedExpression predicate = VectorizedExpression.and(
                VectorizedExpression.greaterThan(VectorizedExpression.column("ID"), 5),
                VectorizedExpression.equalTo(VectorizedExpression.column("NAME"), "v10"));

        Batch filtered = new VectorizedFilter(predicate).apply(batch);

        assertEquals(1, filtered.rowCount());
        assertEquals(10, filtered.intColumn("ID").get(0));
        assertFalse(filtered.column("ID").isNull(0));
    }

    private static Batch batch() {
        Map<String, Class<?>> types = new LinkedHashMap<>();
        types.put("ID", Integer.class);
        types.put("NAME", String.class);
        Batch batch = new Batch(ROWS, List.copyOf(types.keySet()), types);
        for (int i = 0; i < ROWS; i++) {
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("ID", i);
            row.put("NAME", "v" + i);
            batch.addRow(row);
        }
        return batch;
    }
}
