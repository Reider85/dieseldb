package diesel.expression;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.Map;

public record ArithmeticExpression(char operator, Expression left, Expression right) implements Expression {

    private static final String UNSUPPORTED_ARITHMETIC_OPERATOR_PREFIX = "Unsupported arithmetic operator: ";

    @Override
    public Object evaluate(Map<String, Object> existingRow, Map<String, Object> excludedRow) {
        return evaluate(existingRow, excludedRow, EvaluationContext.EMPTY);
    }

    @Override
    public Object evaluate(Map<String, Object> existingRow, Map<String, Object> excludedRow,
                           EvaluationContext context) {
        Object leftValue = left.evaluate(existingRow, excludedRow, context);
        Object rightValue = right.evaluate(existingRow, excludedRow, context);
        if (leftValue == null || rightValue == null) {
            throw new IllegalArgumentException("Arithmetic operator '" + operator
                    + "' cannot be applied to NULL in an UPSERT SET expression");
        }
        if (!(leftValue instanceof Number leftNumber) || !(rightValue instanceof Number rightNumber)) {
            throw new IllegalArgumentException("Arithmetic operator '" + operator
                    + "' requires numeric operands in an UPSERT SET expression");
        }
        return apply(leftNumber, rightNumber);
    }

    private Object apply(Number leftNumber, Number rightNumber) {
        if (leftNumber instanceof BigDecimal || rightNumber instanceof BigDecimal
                || leftNumber instanceof BigInteger || rightNumber instanceof BigInteger) {
            BigDecimal leftDecimal = toBigDecimal(leftNumber);
            BigDecimal rightDecimal = toBigDecimal(rightNumber);
            return switch (operator) {
                case '+' -> leftDecimal.add(rightDecimal);
                case '-' -> leftDecimal.subtract(rightDecimal);
                case '*' -> leftDecimal.multiply(rightDecimal);
                case '/' -> leftDecimal.divide(rightDecimal);
                default -> throw new IllegalArgumentException(UNSUPPORTED_ARITHMETIC_OPERATOR_PREFIX + operator);
            };
        }
        if (isFloating(leftNumber) || isFloating(rightNumber)) {
            double leftDouble = leftNumber.doubleValue();
            double rightDouble = rightNumber.doubleValue();
            return switch (operator) {
                case '+' -> leftDouble + rightDouble;
                case '-' -> leftDouble - rightDouble;
                case '*' -> leftDouble * rightDouble;
                case '/' -> leftDouble / rightDouble;
                default -> throw new IllegalArgumentException(UNSUPPORTED_ARITHMETIC_OPERATOR_PREFIX + operator);
            };
        }
        if (leftNumber instanceof Long || rightNumber instanceof Long) {
            long leftLong = leftNumber.longValue();
            long rightLong = rightNumber.longValue();
            return switch (operator) {
                case '+' -> leftLong + rightLong;
                case '-' -> leftLong - rightLong;
                case '*' -> leftLong * rightLong;
                case '/' -> leftLong / rightLong;
                default -> throw new IllegalArgumentException(UNSUPPORTED_ARITHMETIC_OPERATOR_PREFIX + operator);
            };
        }
        int leftInt = leftNumber.intValue();
        int rightInt = rightNumber.intValue();
        return switch (operator) {
            case '+' -> leftInt + rightInt;
            case '-' -> leftInt - rightInt;
            case '*' -> leftInt * rightInt;
            case '/' -> leftInt / rightInt;
            default -> throw new IllegalArgumentException(UNSUPPORTED_ARITHMETIC_OPERATOR_PREFIX + operator);
        };
    }

    private static boolean isFloating(Number value) {
        return value instanceof Double || value instanceof Float;
    }

    private static BigDecimal toBigDecimal(Number value) {
        if (value instanceof BigDecimal decimal) {
            return decimal;
        }
        return new BigDecimal(value.toString());
    }
}
