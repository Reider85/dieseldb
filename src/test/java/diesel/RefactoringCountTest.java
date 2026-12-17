package diesel;

import diesel.expression.ArithmeticExpression;
import diesel.expression.ColumnReference;
import diesel.expression.ExcludedReference;
import diesel.expression.Expression;
import diesel.expression.FunctionExpression;
import diesel.expression.LiteralExpression;
import diesel.window.WindowFrameSpec;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("query")
class RefactoringCountTest {

    @Test
    void atLeastFiveClassesAreRecords() {
        Class<?>[] refactored = {
                LiteralExpression.class,
                ColumnReference.class,
                ExcludedReference.class,
                ArithmeticExpression.class,
                FunctionExpression.class,
                WindowFrameSpec.Boundary.class
        };
        assertTrue(refactored.length >= 5);
        for (Class<?> type : refactored) {
            assertTrue(type.isRecord(), type.getSimpleName() + " should be a record");
        }
    }

    @Test
    void expressionHierarchyIsSealedAndPermitsOnlyRecords() {
        assertTrue(Expression.class.isSealed());
        Class<?>[] permitted = Expression.class.getPermittedSubclasses();
        assertTrue(permitted.length >= 5);
        for (Class<?> type : permitted) {
            assertTrue(type.isRecord(), type.getSimpleName() + " should be a record");
        }
    }

    @Test
    void recordExpressionSemanticsArePreserved() {
        assertEquals("x", new LiteralExpression("x").evaluate(null, null));
        assertEquals(1, new ColumnReference("id").evaluate(Map.of("id", 1), Map.of()));
        assertEquals(2, new ExcludedReference("id").evaluate(Map.of(), Map.of("id", 2)));

        Object sum = new ArithmeticExpression('+',
                new LiteralExpression(2), new LiteralExpression(3)).evaluate(null, null);
        assertEquals(5, ((Number) sum).intValue());

        FunctionExpression lower = new FunctionExpression("lower",
                List.of(new LiteralExpression("ABC")), String.class);
        assertEquals("LOWER", lower.name());
        assertEquals("abc", lower.evaluate(null, null));
        assertEquals(lower, new FunctionExpression("LOWER",
                List.of(new LiteralExpression("ABC")), String.class));
    }

    @Test
    void windowBoundaryRecordNormalizesNullOffset() {
        WindowFrameSpec.Boundary boundary = new WindowFrameSpec.Boundary(
                WindowFrameSpec.BoundaryKind.CURRENT_ROW, null);
        assertEquals(BigDecimal.ZERO, boundary.offset());
        assertThrows(NullPointerException.class,
                () -> new WindowFrameSpec.Boundary(null, BigDecimal.ZERO));
    }
}
