package diesel.expression;

import diesel.types.UuidType;

import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * A SQL function call inside an expression. Supported functions are NOW(),
 * CURRENT_TIMESTAMP, CURRENT_DATE, CURRENT_USER and NEXTVAL(sequence).
 */
public final class FunctionExpression implements Expression {
    private final String name;
    private final List<Expression> arguments;
    private final Class<?> targetType;

    public FunctionExpression(String name, List<Expression> arguments, Class<?> targetType) {
        this.name = name.toUpperCase(Locale.ROOT);
        this.arguments = List.copyOf(arguments);
        this.targetType = targetType;
    }

    @Override
    public Object evaluate(Map<String, Object> existingRow, Map<String, Object> excludedRow) {
        return evaluate(existingRow, excludedRow, EvaluationContext.EMPTY);
    }

    @Override
    public Object evaluate(Map<String, Object> existingRow, Map<String, Object> excludedRow,
                           EvaluationContext context) {
        return switch (name) {
            case "NOW", "CURRENT_TIMESTAMP" -> temporalValue(context.now().get());
            case "CURRENT_DATE" -> dateValue(context.now().get());
            case "CURRENT_USER" -> context.currentUser();
            case "CURRENT_TENANT" -> context.currentTenant();
            case "NEXTVAL" -> nextValue(existingRow, excludedRow, context);
            case "CURRVAL" -> currValue(existingRow, excludedRow, context);
            case "LOWER" -> stringValue(argument(existingRow, excludedRow, context));
            case "UPPER" -> upperValue(argument(existingRow, excludedRow, context));
            case "GEN_RANDOM_UUID" -> UuidType.randomV4();
            case "UUIDV7", "GEN_RANDOM_UUID_V7" -> UuidType.timeOrderedV7();
            default -> throw new IllegalArgumentException("Unsupported function in DEFAULT expression: " + name);
        };
    }

    private Object nextValue(Map<String, Object> existingRow, Map<String, Object> excludedRow,
                             EvaluationContext context) {
        if (arguments.size() != 1) {
            throw new IllegalArgumentException("NEXTVAL requires exactly one sequence name");
        }
        Object argument = arguments.get(0).evaluate(existingRow, excludedRow);
        if (argument == null) {
            throw new IllegalArgumentException("NEXTVAL requires a sequence name");
        }
        return context.sequenceLookup().apply(argument.toString());
    }

    private Object currValue(Map<String, Object> existingRow, Map<String, Object> excludedRow,
                             EvaluationContext context) {
        if (arguments.size() != 1) {
            throw new IllegalArgumentException("CURRVAL requires exactly one sequence name");
        }
        Object argument = arguments.get(0).evaluate(existingRow, excludedRow);
        if (argument == null) {
            throw new IllegalArgumentException("CURRVAL requires a sequence name");
        }
        return context.currvalLookup().apply(argument.toString());
    }

    private Object argument(Map<String, Object> existingRow, Map<String, Object> excludedRow,
                            EvaluationContext context) {
        if (arguments.size() != 1) {
            throw new IllegalArgumentException(name + " requires exactly one argument");
        }
        return arguments.get(0).evaluate(existingRow, excludedRow, context);
    }

    private Object stringValue(Object value) {
        return value == null ? null : value.toString().toLowerCase(Locale.ROOT);
    }

    private Object upperValue(Object value) {
        return value == null ? null : value.toString().toUpperCase(Locale.ROOT);
    }

    private Object temporalValue(Object value) {
        if (value == null) {
            return null;
        }
        if (targetType == String.class) {
            return value.toString();
        }
        if (targetType == LocalDate.class && value instanceof LocalDateTime dateTime) {
            return dateTime.toLocalDate();
        }
        return value;
    }

    private Object dateValue(Object value) {
        if (value == null) {
            return null;
        }
        if (targetType == String.class) {
            return value.toString();
        }
        if (value instanceof LocalDateTime dateTime) {
            return dateTime.toLocalDate();
        }
        return value;
    }
}
