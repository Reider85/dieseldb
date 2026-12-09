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
class VectorizedExpressionTest {

    private static final int ROWS = 1024;

    @Test
    void addConstantComputesAll1024IntValues() {
        Batch batch = numericBatch();
        Column result = VectorizedExpression.add(VectorizedExpression.column("ID"), 1).evaluate(batch);

        assertEquals(ROWS, result.size());
        assertTrue(result instanceof IntColumn);
        IntColumn values = (IntColumn) result;
        for (int i = 0; i < ROWS; i++) {
            if (i == 0) {
                assertTrue(result.isNull(i));
            } else {
                assertEquals(i + 1, values.get(i), "row " + i);
                assertFalse(result.isNull(i));
            }
        }
    }

    @Test
    void addConstantComputesLongAndDoubleValues() {
        Batch batch = numericBatch();
        Column longs = VectorizedExpression.add(VectorizedExpression.column("LONG"), 10L).evaluate(batch);
        Column doubles = VectorizedExpression.add(VectorizedExpression.column("DOUBLE"), 0.5d).evaluate(batch);

        assertTrue(longs instanceof LongColumn);
        assertTrue(doubles instanceof DoubleColumn);
        for (int i = 0; i < ROWS; i++) {
            assertEquals(i * 2L + 10L, ((LongColumn) longs).get(i));
            assertEquals(i / 2.0d + 0.5d, ((DoubleColumn) doubles).get(i), 0.0d);
        }
    }

    @Test
    void greaterThanBuildsCorrectSelectionMask() {
        Batch batch = numericBatch();
        boolean[] mask = VectorizedExpression.greaterThan(VectorizedExpression.column("ID"), 5)
                .evaluateMask(batch);

        assertEquals(ROWS, mask.length);
        int matches = 0;
        for (int i = 0; i < ROWS; i++) {
            assertEquals(i > 5, mask[i], "row " + i);
            if (mask[i]) {
                matches++;
            }
        }
        assertEquals(ROWS - 6, matches);
    }

    @Test
    void lowerComputesEveryStringAndKeepsNulls() {
        Batch batch = stringBatch();
        Column result = VectorizedExpression.lower(VectorizedExpression.column("NAME")).evaluate(batch);

        assertEquals(ROWS, result.size());
        assertTrue(result instanceof StringColumn);
        for (int i = 0; i < ROWS; i++) {
            if (i == 7) {
                assertTrue(result.isNull(i));
            } else {
                assertEquals(("Value" + i).toLowerCase(), ((StringColumn) result).get(i));
            }
        }
    }

    @Test
    void nullOperandsNeverMatch() {
        Batch batch = numericBatch();
        boolean[] mask = VectorizedExpression.greaterThan(VectorizedExpression.column("ID"), -1)
                .evaluateMask(batch);
        assertFalse(mask[0]);
        assertTrue(mask[1]);
    }

    @Test
    void andOrSkipTheRightBranchForDecidedRows() {
        Batch batch = numericBatch();

        RecordingExpression andRight = new RecordingExpression();
        VectorizedExpression.and(VectorizedExpression.greaterThan(VectorizedExpression.column("ID"), 5), andRight)
                .evaluateMask(batch);
        assertFalse(andRight.active[0]);
        assertFalse(andRight.active[5]);
        assertTrue(andRight.active[6]);
        assertTrue(andRight.active[1023]);

        RecordingExpression orRight = new RecordingExpression();
        VectorizedExpression.or(VectorizedExpression.greaterThan(VectorizedExpression.column("ID"), 5), orRight)
                .evaluateMask(batch);
        assertTrue(orRight.active[0]);
        assertFalse(orRight.active[6]);
    }

    private static final class RecordingExpression extends VectorizedExpression {

        private final boolean[] active = new boolean[ROWS];

        @Override
        public Column evaluate(Batch batch) {
            throw new AssertionError("The right branch must not be evaluated");
        }

        @Override
        public boolean[] evaluateMask(Batch batch, boolean[] activeRows) {
            for (int i = 0; i < ROWS; i++) {
                active[i] = isActive(activeRows, i);
            }
            return new boolean[ROWS];
        }
    }

    private static Batch numericBatch() {
        Map<String, Class<?>> types = new LinkedHashMap<>();
        types.put("ID", Integer.class);
        types.put("LONG", Long.class);
        types.put("DOUBLE", Double.class);
        Batch batch = new Batch(ROWS, List.copyOf(types.keySet()), types);
        for (int i = 0; i < ROWS; i++) {
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("ID", i == 0 ? null : i);
            row.put("LONG", i * 2L);
            row.put("DOUBLE", i / 2.0d);
            batch.addRow(row);
        }
        return batch;
    }

    private static Batch stringBatch() {
        Map<String, Class<?>> types = new LinkedHashMap<>();
        types.put("NAME", String.class);
        Batch batch = new Batch(ROWS, List.of("NAME"), types);
        for (int i = 0; i < ROWS; i++) {
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("NAME", i == 7 ? null : "Value" + i);
            batch.addRow(row);
        }
        return batch;
    }
}
