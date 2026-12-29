package diesel.executor.vectorized;

import java.util.Locale;
import java.util.Objects;

/**
 * Vectorized expression tree operating on a whole {@link Batch} at a time.
 *
 * Value expressions ({@link #column(String)}, {@link #add}, {@link #lower})
 * produce a new {@link Column}; predicates ({@link #greaterThan}, {@link #and},
 * {@link #or}) expose a row mask. SQL UNKNOWN (a null operand) never matches.
 * AND/OR narrow the {@code active} mask before evaluating their right child,
 * so rows already decided by the left child are not computed at all.
 */
public abstract class VectorizedExpression {


    private static final String ARG_RIGHT_KEY = "right";

    protected VectorizedExpression() {
    }

    /** Evaluates a value expression into a new column with {@code batch.rowCount()} rows. */
    public abstract Column evaluate(Batch batch);

    public final boolean[] evaluateMask(Batch batch) {
        return evaluateMask(batch, null);
    }

    /**
     * Evaluates a predicate into a selection mask. {@code active == null} means
     * every row is still in play; otherwise rows marked false are skipped.
     */
    public boolean[] evaluateMask(Batch batch, boolean[] active) {
        Column value = evaluate(batch);
        boolean[] result = new boolean[value.size()];
        for (int row = 0; row < result.length; row++) {
            result[row] = isActive(active, row) && !value.isNull(row)
                    && Integer.valueOf(1).equals(value.getObject(row));
        }
        return result;
    }

    protected static boolean isActive(boolean[] active, int row) {
        return active == null || (row < active.length && active[row]);
    }

    public static VectorizedExpression column(String name) {
        return new ColumnExpression(name);
    }

    public static VectorizedExpression literal(Object value) {
        return new LiteralExpression(value);
    }

    public static VectorizedExpression add(VectorizedExpression left, Object right) {
        return new AddExpression(left, literal(right));
    }

    public static VectorizedExpression add(Object left, VectorizedExpression right) {
        return new AddExpression(literal(left), right);
    }

    public static VectorizedExpression greaterThan(VectorizedExpression left, Object right) {
        return new CompareExpression(left, literal(right), CompareOperator.GREATER_THAN);
    }

    public static VectorizedExpression lessThan(VectorizedExpression left, Object right) {
        return new CompareExpression(left, literal(right), CompareOperator.LESS_THAN);
    }

    public static VectorizedExpression equalTo(VectorizedExpression left, Object right) {
        return new CompareExpression(left, literal(right), CompareOperator.EQUALS);
    }

    public static VectorizedExpression lower(VectorizedExpression operand) {
        return new LowerExpression(operand);
    }

    public static VectorizedExpression lower(String columnName) {
        return new LowerExpression(column(columnName));
    }

    public static VectorizedExpression and(VectorizedExpression left, VectorizedExpression right) {
        return new BooleanExpression(left, right, true);
    }

    public static VectorizedExpression or(VectorizedExpression left, VectorizedExpression right) {
        return new BooleanExpression(left, right, false);
    }

    private enum CompareOperator { GREATER_THAN, LESS_THAN, EQUALS }

    private static Column newColumn(String name, Class<?> type, int size) {
        if (type == int.class || type == Integer.class || type == short.class || type == Short.class
                || type == byte.class || type == Byte.class) {
            return new IntColumn(name, size);
        }
        if (type == long.class || type == Long.class) {
            return new LongColumn(name, size);
        }
        if (type == double.class || type == Double.class || type == float.class || type == Float.class) {
            return new DoubleColumn(name, size);
        }
        if (type == null || type == String.class || type == CharSequence.class) {
            return new StringColumn(name, size);
        }
        throw new IllegalArgumentException("Unsupported vectorized expression type: " + type.getName());
    }

    private static Object coerce(Object value, Class<?> type) {
        if (value == null) {
            return null;
        }
        if (isIntType(type)) {
            return coerceInt(value);
        }
        if (isLongType(type)) {
            return coerceLong(value);
        }
        if (isDoubleType(type)) {
            return coerceDouble(value);
        }
        return value.toString();
    }

    private static boolean isIntType(Class<?> type) {
        return type == int.class || type == Integer.class || type == short.class || type == Short.class
                || type == byte.class || type == Byte.class;
    }

    private static boolean isLongType(Class<?> type) {
        return type == long.class || type == Long.class;
    }

    private static boolean isDoubleType(Class<?> type) {
        return type == double.class || type == Double.class || type == float.class || type == Float.class;
    }

    private static Object coerceInt(Object value) {
        return value instanceof Number number ? number.intValue() : Integer.parseInt(value.toString().trim());
    }

    private static Object coerceLong(Object value) {
        return value instanceof Number number ? number.longValue() : Long.parseLong(value.toString().trim());
    }

    private static Object coerceDouble(Object value) {
        return value instanceof Number number ? number.doubleValue() : Double.parseDouble(value.toString().trim());
    }

    @FunctionalInterface
    private interface ValueAt {
        Object get(int row);
    }

    private static Column fill(String name, Class<?> type, int size, ValueAt valueAt) {
        Column result = newColumn(name, type, size);
        for (int row = 0; row < size; row++) {
            result.append(valueAt.get(row));
        }
        return result;
    }

    private static final class ColumnExpression extends VectorizedExpression {

        private final String name;

        private ColumnExpression(String name) {
            this.name = Objects.requireNonNull(name, "name");
        }

        @Override
        public Column evaluate(Batch batch) {
            return batch.column(name);
        }
    }

    private static final class LiteralExpression extends VectorizedExpression {

        private final Object value;

        private LiteralExpression(Object value) {
            if (value == null) {
                throw new IllegalArgumentException("A vectorized literal cannot be null");
            }
            this.value = value;
        }

        @Override
        public Column evaluate(Batch batch) {
            int size = batch.rowCount();
            return fill("literal", value.getClass(), size, row -> value);
        }
    }

    private static final class AddExpression extends VectorizedExpression {

        private final VectorizedExpression left;
        private final VectorizedExpression right;

        private AddExpression(VectorizedExpression left, VectorizedExpression right) {
            this.left = Objects.requireNonNull(left, "left");
            this.right = Objects.requireNonNull(right, ARG_RIGHT_KEY);
        }

        @Override
        public Column evaluate(Batch batch) {
            Column source = left.evaluate(batch);
            int size = source.size();
            Column constantResult = addConstant(source, size);
            if (constantResult != null) {
                return constantResult;
            }
            Column operand = right.evaluate(batch);
            Class<?> type = source instanceof StringColumn ? String.class : double.class;
            return addGeneral(source, operand, type, size);
        }

        private Column addConstant(Column source, int size) {
            // Prompt 50 (java:S2259): a SQL NULL literal has a null value and
            // coerce(null, ...) returns null; fall back to the row-wise path.
            if (right instanceof LiteralExpression literal && literal.value == null) {
                return null;
            }
            if (source instanceof IntColumn ints && right instanceof LiteralExpression literal) {
                return addIntConstant(ints, literal, size);
            }
            if (source instanceof LongColumn longs && right instanceof LiteralExpression literal) {
                return addLongConstant(longs, literal, size);
            }
            if (source instanceof DoubleColumn doubles && right instanceof LiteralExpression literal) {
                return addDoubleConstant(doubles, literal, size);
            }
            return null;
        }

        private Column addIntConstant(IntColumn ints, LiteralExpression literal, int size) {
            int[] values = SimdAccelerator.addConstant(ints.values(),
                    ((Number) coerce(literal.value, int.class)).intValue(), size);
            return fill("sum", int.class, size, row -> ints.isNull(row) ? null : values[row]);
        }

        private Column addLongConstant(LongColumn longs, LiteralExpression literal, int size) {
            long[] values = SimdAccelerator.addConstant(longs.values(),
                    ((Number) coerce(literal.value, long.class)).longValue(), size);
            return fill("sum", long.class, size, row -> longs.isNull(row) ? null : values[row]);
        }

        private Column addDoubleConstant(DoubleColumn doubles, LiteralExpression literal, int size) {
            double[] values = SimdAccelerator.addConstant(doubles.values(),
                    ((Number) coerce(literal.value, double.class)).doubleValue(), size);
            return fill("sum", double.class, size, row -> doubles.isNull(row) ? null : values[row]);
        }

        private static Column addGeneral(Column source, Column operand, Class<?> type, int size) {
            return fill("sum", type, size, row -> {
                Object a = source.getObject(row);
                Object b = operand.getObject(row);
                if (a == null || b == null) {
                    return null;
                }
                if (type == String.class) {
                    return a.toString() + b.toString();
                }
                return coerce(((Number) a).doubleValue() + ((Number) b).doubleValue(), type);
            });
        }
    }

    private static final class CompareExpression extends VectorizedExpression {

        private final VectorizedExpression left;
        private final VectorizedExpression right;
        private final CompareOperator operator;

        private CompareExpression(VectorizedExpression left, VectorizedExpression right,
                                  CompareOperator operator) {
            this.left = Objects.requireNonNull(left, "left");
            this.right = Objects.requireNonNull(right, ARG_RIGHT_KEY);
            this.operator = operator;
        }

        @Override
        public Column evaluate(Batch batch) {
            boolean[] mask = evaluateMask(batch, null);
            return predicateColumn(mask);
        }

        @Override
        public boolean[] evaluateMask(Batch batch, boolean[] active) {
            Column source = left.evaluate(batch);
            int size = source.size();
            boolean[] result = new boolean[size];
            Object literal = right instanceof LiteralExpression single ? single.value : null;
            Column operand = literal == null ? right.evaluate(batch) : null;

            if (source instanceof IntColumn ints) {
                compareInts(result, ints, source, active, size, literal);
            } else if (source instanceof LongColumn longs) {
                compareLongs(result, longs, source, active, size, literal);
            } else if (source instanceof DoubleColumn doubles) {
                compareDoubles(result, doubles, source, active, size, literal);
            } else {
                compareObjects(result, source, operand, literal, active, size);
            }
            return result;
        }

        private void compareInts(boolean[] result, IntColumn ints, Column source, boolean[] active,
                                 int size, Object literal) {
            int threshold = literal == null ? 0 : ((Number) coerce(literal, int.class)).intValue();
            int[] values = new int[size];
            int[] rows = new int[size];
            int count = gather(ints.values(), source, active, size, values, rows);
            boolean[] computed = compare(SimdAccelerator.greaterThan(values, threshold, count),
                    values, threshold, count);
            scatter(result, computed, rows, count);
        }

        private void compareLongs(boolean[] result, LongColumn longs, Column source, boolean[] active,
                                  int size, Object literal) {
            long threshold = literal == null ? 0L : ((Number) coerce(literal, long.class)).longValue();
            long[] values = new long[size];
            int[] rows = new int[size];
            int count = gather(longs.values(), source, active, size, values, rows);
            boolean[] computed = compare(SimdAccelerator.greaterThan(values, threshold, count),
                    values, threshold, count);
            scatter(result, computed, rows, count);
        }

        private void compareDoubles(boolean[] result, DoubleColumn doubles, Column source, boolean[] active,
                                    int size, Object literal) {
            double threshold = literal == null ? 0.0d : ((Number) coerce(literal, double.class)).doubleValue();
            double[] values = new double[size];
            int[] rows = new int[size];
            int count = gather(doubles.values(), source, active, size, values, rows);
            boolean[] computed = compare(SimdAccelerator.greaterThan(values, threshold, count),
                    values, threshold, count);
            scatter(result, computed, rows, count);
        }

        private void compareObjects(boolean[] result, Column source, Column operand,
                                    Object literal, boolean[] active, int size) {
            for (int row = 0; row < size; row++) {
                if (!isActive(active, row) || source.isNull(row)) {
                    continue;
                }
                Object a = source.getObject(row);
                Object b = rightOperand(operand, literal, row);
                if (a == null || b == null) {
                    continue;
                }
                result[row] = matches(compareValues(a, b));
            }
        }

        private static Object rightOperand(Column operand, Object literal, int row) {
            return literal != null ? literal : operand.getObject(row);
        }

        private static int compareValues(Object a, Object b) {
            if (a instanceof Number && b instanceof Number) {
                return Double.compare(((Number) a).doubleValue(), ((Number) b).doubleValue());
            }
            return a.toString().compareTo(b.toString());
        }

        private boolean matches(int comparison) {
            return switch (operator) {
                case GREATER_THAN -> comparison > 0;
                case LESS_THAN -> comparison < 0;
                case EQUALS -> comparison == 0;
            };
        }

        private static int gather(int[] values, Column source, boolean[] active, int size,
                                  int[] out, int[] rows) {
            int count = 0;
            for (int row = 0; row < size; row++) {
                if (isActive(active, row) && !source.isNull(row)) {
                    out[count] = values[row];
                    rows[count] = row;
                    count++;
                }
            }
            return count;
        }

        private static int gather(long[] values, Column source, boolean[] active, int size,
                                  long[] out, int[] rows) {
            int count = 0;
            for (int row = 0; row < size; row++) {
                if (isActive(active, row) && !source.isNull(row)) {
                    out[count] = values[row];
                    rows[count] = row;
                    count++;
                }
            }
            return count;
        }

        private static int gather(double[] values, Column source, boolean[] active, int size,
                                  double[] out, int[] rows) {
            int count = 0;
            for (int row = 0; row < size; row++) {
                if (isActive(active, row) && !source.isNull(row)) {
                    out[count] = values[row];
                    rows[count] = row;
                    count++;
                }
            }
            return count;
        }

        private boolean[] compare(boolean[] greater, int[] values, int threshold, int count) {
            return switch (operator) {
                case GREATER_THAN -> greater;
                case LESS_THAN -> SimdAccelerator.greaterThan(negate(values, count), -threshold, count);
                case EQUALS -> equalTo(values, threshold, count);
            };
        }

        private static int[] negate(int[] values, int count) {
            int[] negated = new int[count];
            for (int i = 0; i < count; i++) {
                negated[i] = -values[i];
            }
            return negated;
        }

        private static boolean[] equalTo(int[] values, int threshold, int count) {
            boolean[] equal = new boolean[count];
            for (int i = 0; i < count; i++) {
                equal[i] = values[i] == threshold;
            }
            return equal;
        }

        private boolean[] compare(boolean[] greater, long[] values, long threshold, int count) {
            return switch (operator) {
                case GREATER_THAN -> greater;
                case LESS_THAN -> SimdAccelerator.greaterThan(negate(values, count), -threshold, count);
                case EQUALS -> equalTo(values, threshold, count);
            };
        }

        private static long[] negate(long[] values, int count) {
            long[] negated = new long[count];
            for (int i = 0; i < count; i++) {
                negated[i] = -values[i];
            }
            return negated;
        }

        private static boolean[] equalTo(long[] values, long threshold, int count) {
            boolean[] equal = new boolean[count];
            for (int i = 0; i < count; i++) {
                equal[i] = values[i] == threshold;
            }
            return equal;
        }

        private boolean[] compare(boolean[] greater, double[] values, double threshold, int count) {
            return switch (operator) {
                case GREATER_THAN -> greater;
                case LESS_THAN -> SimdAccelerator.greaterThan(negate(values, count), -threshold, count);
                case EQUALS -> equalTo(values, threshold, count);
            };
        }

        private static double[] negate(double[] values, int count) {
            double[] negated = new double[count];
            for (int i = 0; i < count; i++) {
                negated[i] = -values[i];
            }
            return negated;
        }

        private static boolean[] equalTo(double[] values, double threshold, int count) {
            boolean[] equal = new boolean[count];
            for (int i = 0; i < count; i++) {
                equal[i] = values[i] == threshold;
            }
            return equal;
        }

        private static void scatter(boolean[] result, boolean[] computed, int[] rows, int count) {
            for (int i = 0; i < count; i++) {
                result[rows[i]] = computed[i];
            }
        }
    }

    private static final class LowerExpression extends VectorizedExpression {

        private final VectorizedExpression operand;

        private LowerExpression(VectorizedExpression operand) {
            this.operand = Objects.requireNonNull(operand, "operand");
        }

        @Override
        public Column evaluate(Batch batch) {
            Column source = operand.evaluate(batch);
            int size = source.size();
            return fill("lower", String.class, size, row -> {
                Object value = source.getObject(row);
                return value == null ? null : value.toString().toLowerCase(Locale.ROOT);
            });
        }
    }

    private static final class BooleanExpression extends VectorizedExpression {

        private final VectorizedExpression left;
        private final VectorizedExpression right;
        private final boolean isAnd;

        private BooleanExpression(VectorizedExpression left, VectorizedExpression right, boolean isAnd) {
            this.left = Objects.requireNonNull(left, "left");
            this.right = Objects.requireNonNull(right, ARG_RIGHT_KEY);
            this.isAnd = isAnd;
        }

        @Override
        public Column evaluate(Batch batch) {
            return predicateColumn(evaluateMask(batch, null));
        }

        @Override
        public boolean[] evaluateMask(Batch batch, boolean[] active) {
            boolean[] leftMask = left.evaluateMask(batch, active);
            int size = leftMask.length;
            boolean[] rightActive = new boolean[size];
            for (int row = 0; row < size; row++) {
                boolean pending = isAnd ? leftMask[row] : !leftMask[row];
                rightActive[row] = isActive(active, row) && pending;
            }
            boolean[] rightMask = right.evaluateMask(batch, rightActive);
            boolean[] result = new boolean[size];
            for (int row = 0; row < size; row++) {
                result[row] = isAnd ? leftMask[row] && rightMask[row] : leftMask[row] || rightMask[row];
                if (!isActive(active, row)) {
                    result[row] = false;
                }
            }
            return result;
        }
    }

    private static Column predicateColumn(boolean[] mask) {
        Column result = new IntColumn("predicate", mask.length);
        for (boolean match : mask) {
            result.append(match ? 1 : null);
        }
        return result;
    }
}
