package diesel.function;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;

public final class FunctionTypes {
    private static final Map<String, Class<?>> TYPES = Map.ofEntries(
            Map.entry("STRING", String.class),
            Map.entry("INTEGER", Integer.class),
            Map.entry("INT", Integer.class),
            Map.entry("LONG", Long.class),
            Map.entry("BIGINT", Long.class),
            Map.entry("SHORT", Short.class),
            Map.entry("BYTE", Byte.class),
            Map.entry("DECIMAL", BigDecimal.class),
            Map.entry("BIGDECIMAL", BigDecimal.class),
            Map.entry("FLOAT", Float.class),
            Map.entry("DOUBLE", Double.class),
            Map.entry("BOOLEAN", Boolean.class),
            Map.entry("CHAR", Character.class),
            Map.entry("UUID", UUID.class),
            Map.entry("DATE", LocalDate.class),
            Map.entry("DATETIME", LocalDateTime.class));

    private FunctionTypes() {
    }

    public static Class<?> javaType(String typeName) {
        Class<?> type = TYPES.get(typeName.trim().toUpperCase(Locale.ROOT));
        if (type == null) {
            throw new IllegalArgumentException("Unsupported function type: " + typeName);
        }
        return type;
    }

    public static String canonicalTypeName(Class<?> type) {
        if (type == null) {
            return "NULL";
        }
        if (type == Integer.class) {
            return "INTEGER";
        }
        if (type == Long.class) {
            return "LONG";
        }
        if (type == BigDecimal.class) {
            return "DECIMAL";
        }
        if (type == LocalDateTime.class) {
            return "DATETIME";
        }
        String simple = type.getSimpleName();
        return simple.isEmpty() ? type.getName() : simple.toUpperCase(Locale.ROOT);
    }

    public static boolean isNumeric(Class<?> type) {
        return type == Integer.class || type == Long.class || type == Short.class || type == Byte.class
                || type == Float.class || type == Double.class || type == BigDecimal.class;
    }

    public static Object coerce(Object value, Class<?> type) {
        if (value == null || type == null || type == Object.class || type.isInstance(value)) {
            return value;
        }
        Object numeric = coerceIfNumeric(value, type);
        if (numeric != null) {
            return numeric;
        }
        return coerceToNonNumeric(value, type);
    }

    private static Object coerceIfNumeric(Object value, Class<?> type) {
        if (value instanceof Number number && isNumeric(type)) {
            return coerceNumber(number, type);
        }
        return null;
    }

    private static Object coerceToNonNumeric(Object value, Class<?> type) {
        if (type == String.class) {
            return String.valueOf(value);
        }
        if (isBooleanType(type) && value instanceof String text) {
            return Boolean.valueOf(text);
        }
        throw new IllegalArgumentException("Cannot convert function value " + value + " to " + type.getSimpleName());
    }

    private static boolean isBooleanType(Class<?> type) {
        return type == Boolean.class || type == boolean.class;
    }

    private static Object coerceNumber(Number number, Class<?> type) {
        if (type == Integer.class) {
            return number.intValue();
        }
        if (type == Long.class) {
            return number.longValue();
        }
        if (type == Short.class) {
            return number.shortValue();
        }
        if (type == Byte.class) {
            return number.byteValue();
        }
        if (type == Float.class) {
            return number.floatValue();
        }
        if (type == Double.class) {
            return number.doubleValue();
        }
        if (type == BigDecimal.class) {
            return number instanceof BigDecimal decimal ? decimal : new BigDecimal(number.toString());
        }
        return null;
    }

    public static List<Class<?>> typesOf(List<Object> values) {
        return values.stream().map(v -> v == null ? Object.class : v.getClass()).toList();
    }
}
