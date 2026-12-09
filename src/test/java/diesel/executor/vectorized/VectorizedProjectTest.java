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
class VectorizedProjectTest {

    private static final int ROWS = 1024;

    @Test
    void selectsOnlyRequestedColumns() {
        Batch projected = new VectorizedProject(List.of("ID", "NAME")).apply(batch());

        assertEquals(List.of("ID", "NAME"), projected.columnNames());
        assertEquals(ROWS, projected.rowCount());
        for (int i = 0; i < ROWS; i++) {
            assertEquals(i, projected.intColumn("ID").get(i));
            if (i == 7) {
                assertTrue(projected.column("NAME").isNull(i));
            } else {
                assertEquals("Value" + i, projected.stringColumn("NAME").get(i));
            }
        }
    }

    @Test
    void computesNamedExpressionColumns() {
        Map<String, VectorizedExpression> expressions = new LinkedHashMap<>();
        expressions.put("NEXT", VectorizedExpression.add(VectorizedExpression.column("ID"), 1));
        expressions.put("LNAME", VectorizedExpression.lower(VectorizedExpression.column("NAME")));

        Batch projected = new VectorizedProject(List.of("ID"), expressions).apply(batch());

        assertEquals(List.of("ID", "NEXT", "LNAME"), projected.columnNames());
        assertEquals(ROWS, projected.rowCount());
        for (int i = 0; i < ROWS; i++) {
            assertEquals(i, projected.intColumn("ID").get(i));
            assertEquals(i + 1, projected.intColumn("NEXT").get(i));
            if (i == 7) {
                assertTrue(projected.column("LNAME").isNull(i));
            } else {
                assertEquals(("Value" + i).toLowerCase(), projected.stringColumn("LNAME").get(i));
            }
        }
    }

    @Test
    void preservesNullBitmapInComputedColumns() {
        Batch source = batch();
        Batch projected = new VectorizedProject(List.of("ID"),
                Map.of("LNAME", VectorizedExpression.lower(VectorizedExpression.column("NAME"))))
                .apply(source);

        for (int i = 0; i < ROWS; i++) {
            if (i == 7) {
                assertTrue(projected.column("LNAME").isNull(i));
            } else {
                assertFalse(projected.column("LNAME").isNull(i));
            }
        }
    }

    private static Batch batch() {
        Map<String, Class<?>> types = new LinkedHashMap<>();
        types.put("ID", Integer.class);
        types.put("LONG", Long.class);
        types.put("NAME", String.class);
        Batch batch = new Batch(ROWS, List.copyOf(types.keySet()), types);
        for (int i = 0; i < ROWS; i++) {
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("ID", i);
            row.put("LONG", i * 2L);
            row.put("NAME", i == 7 ? null : "Value" + i);
            batch.addRow(row);
        }
        return batch;
    }
}
