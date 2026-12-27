package diesel.types;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;

/** SQL ARRAY support: values are immutable-by-convention {@code List} objects. */
public final class ArrayType {
    public static final String TYPE_NAME = "ARRAY";

    private ArrayType() {
        throw new AssertionError("No instances");
    }

    public static boolean isArrayType(String typeName) {
        return typeName != null && typeName.toUpperCase(Locale.ROOT).endsWith("[]");
    }

    public static int arrayDepth(String typeName) {
        if (!isArrayType(typeName)) {
            return 0;
        }
        int depth = 0;
        String upper = typeName.toUpperCase(Locale.ROOT);
        while (upper.endsWith("[]")) {
            depth++;
            upper = upper.substring(0, upper.length() - 2);
        }
        return depth;
    }

    public static Class<?> elementClass(String typeName) {
        if (!isArrayType(typeName)) {
            return null;
        }
        String base = typeName.toUpperCase(Locale.ROOT);
        while (base.endsWith("[]")) {
            base = base.substring(0, base.length() - 2);
        }
        return switch (base) {
            case "INTEGER", "INT" -> Integer.class;
            case "LONG", "BIGINT" -> Long.class;
            case "SHORT" -> Short.class;
            case "BYTE" -> Byte.class;
            case "DECIMAL", "BIGDECIMAL" -> java.math.BigDecimal.class;
            case "FLOAT" -> Float.class;
            case "DOUBLE" -> Double.class;
            case "BOOLEAN", "BOOL" -> Boolean.class;
            case "UUID" -> java.util.UUID.class;
            case "CHAR" -> Character.class;
            default -> String.class;
        };
    }

    /** Parses a PostgreSQL-style array literal such as {@code {1,2,3}} or {@code {{a,b},{c}}}. */
    @SuppressWarnings("java:S1168") // null encodes SQL NULL; an empty list is an empty array literal '{}'
    public static List<Object> parse(String text) {
        if (text == null) {
            return null;
        }
        String source = text.trim();
        if (source.startsWith("{") && source.endsWith("}")) {
            source = source.substring(1, source.length() - 1);
        } else if (source.startsWith("[") && source.endsWith("]")) {
            source = source.substring(1, source.length() - 1);
        }
        if (source.trim().isEmpty()) {
            return new ArrayList<>();
        }
        return parseElements(source);
    }

    /** Parses and coerces each scalar element to the declared element type. */
    public static List<Object> parse(String text, Class<?> elementType, int depth) {
        List<Object> values = parse(text);
        return values == null ? null : coerce(values, elementType, depth);
    }

    private static List<Object> parseElements(String source) {
        List<Object> result = new ArrayList<>();
        int position = 0;
        while (position <= source.length()) {
            position = skipWhitespace(source, position);
            if (position >= source.length()) {
                break;
            }
            char current = source.charAt(position);
            if (current == '{') {
                int end = matchingBrace(source, position, '{', '}');
                result.add(parse(source.substring(position, end + 1)));
                position = end + 1;
            } else if (current == '"') {
                position = readQuoted(source, position, result);
            } else {
                int end = position;
                while (end < source.length() && source.charAt(end) != ',') {
                    end++;
                }
                result.add(source.substring(position, end).trim());
                position = end;
            }
            position = skipWhitespace(source, position);
            if (position >= source.length() || source.charAt(position) != ',') {
                break;
            }
            position++;
        }
        return result;
    }

    private static int skipWhitespace(String source, int position) {
        while (position < source.length() && Character.isWhitespace(source.charAt(position))) {
            position++;
        }
        return position;
    }

    private static int readQuoted(String source, int position, List<Object> result) {
        StringBuilder quoted = new StringBuilder();
        position++;
        while (position < source.length()) {
            char ch = source.charAt(position++);
            if (ch == '\\' && position < source.length()) {
                quoted.append(source.charAt(position++));
            } else if (ch == '"') {
                if (!isEscapedQuote(source, position)) {
                    break;
                }
                quoted.append('"');
                position++;
            } else {
                quoted.append(ch);
            }
        }
        result.add(quoted.toString());
        return position;
    }

    private static boolean isEscapedQuote(String source, int position) {
        return position < source.length() && source.charAt(position) == '"';
    }

    private static int matchingBrace(String text, int open, char left, char right) {
        int depth = 0;
        boolean quoted = false;
        int i = open;
        while (i < text.length()) {
            char ch = text.charAt(i);
            if (ch == '\\' && quoted && i + 1 < text.length()) {
                i++;
            } else if (ch == '"') {
                quoted = !quoted;
            } else if (!quoted && ch == left) {
                depth++;
            } else if (!quoted && ch == right) {
                depth--;
                if (depth == 0) {
                    return i;
                }
            }
            i++;
        }
        return text.length() - 1;
    }

    private static List<Object> coerce(List<Object> values, Class<?> elementType, int depth) {
        List<Object> result = new ArrayList<>(values.size());
        for (Object value : values) {
            if (value instanceof List<?> nested && depth > 1) {
                result.add(coerce(new ArrayList<>(nested), elementType, depth - 1));
            } else {
                result.add(coerceScalar(value, elementType));
            }
        }
        return result;
    }

    private static Object coerceScalar(Object value, Class<?> elementType) {
        if (value == null || elementType == null || elementType == String.class) {
            return value;
        }
        if (elementType.isInstance(value)) {
            return value;
        }
        String text = String.valueOf(value);
        if (elementType == Integer.class) return Integer.valueOf(text);
        if (elementType == Long.class) return Long.valueOf(text);
        if (elementType == Short.class) return Short.valueOf(text);
        if (elementType == Byte.class) return Byte.valueOf(text);
        if (elementType == Float.class) return Float.valueOf(text);
        if (elementType == Double.class) return Double.valueOf(text);
        if (elementType == Boolean.class) return Boolean.valueOf(text);
        if (elementType == java.math.BigDecimal.class) return new java.math.BigDecimal(text);
        if (elementType == java.util.UUID.class) return java.util.UUID.fromString(text);
        return text;
    }

    @SuppressWarnings("java:S1168") // null encodes SQL NULL; an empty list is an empty array value
    public static List<Object> asList(Object value) {
        if (value == null) {
            return null;
        }
        if (value instanceof List<?> list) {
            return new ArrayList<>(list);
        }
        if (value instanceof CharSequence text) {
            return parse(text.toString());
        }
        if (value.getClass().isArray()) {
            int length = java.lang.reflect.Array.getLength(value);
            List<Object> result = new ArrayList<>(length);
            for (int i = 0; i < length; i++) {
                result.add(java.lang.reflect.Array.get(value, i));
            }
            return result;
        }
        return null;
    }

    /** Renders a value in PostgreSQL array-literal form, quoting string elements. */
    public static String canonical(Object value) {
        if (value == null) {
            return null;
        }
        if (value instanceof List<?> list) {
            StringBuilder text = new StringBuilder("{");
            for (int i = 0; i < list.size(); i++) {
                if (i > 0) {
                    text.append(',');
                }
                text.append(render(list.get(i)));
            }
            return text.append('}').toString();
        }
        return render(value);
    }

    private static String render(Object value) {
        if (value == null) {
            return "NULL";
        }
        if (value instanceof List<?> nested) {
            return canonical(nested);
        }
        if (value instanceof CharSequence || value instanceof Character) {
            return '"' + String.valueOf(value).replace("\\", "\\\\").replace("\"", "\\\"") + '"';
        }
        return String.valueOf(value);
    }

    public static boolean overlaps(Object left, Object right) {
        List<Object> leftList = asList(left);
        List<Object> rightList = asList(right);
        if (leftList == null || rightList == null) {
            return false;
        }
        Set<String> rightKeys = keys(rightList);
        for (String key : keys(leftList)) {
            if (rightKeys.contains(key)) {
                return true;
            }
        }
        return false;
    }

    public static boolean contains(Object left, Object right) {
        List<Object> leftList = asList(left);
        List<Object> rightList = asList(right);
        if (leftList == null || rightList == null) {
            return false;
        }
        return keys(leftList).containsAll(keys(rightList));
    }

    public static boolean containedBy(Object left, Object right) {
        return contains(right, left);
    }

    public static List<Object> concat(Object left, Object right) {
        List<Object> result = new ArrayList<>();
        List<Object> leftList = asList(left);
        List<Object> rightList = asList(right);
        if (leftList != null) {
            result.addAll(leftList);
        } else if (left != null) {
            result.add(left);
        }
        if (rightList != null) {
            result.addAll(rightList);
        } else if (right != null) {
            result.add(right);
        }
        return result;
    }

    private static Set<String> keys(List<Object> values) {
        Set<String> result = new LinkedHashSet<>();
        for (Object value : values) {
            result.add(value instanceof List<?> nested ? canonical(nested) : String.valueOf(value));
        }
        return result;
    }

    /** Coerces a parsed literal to the element type of a sample array value. */
    public static List<Object> coerceLike(Object sample, List<Object> values) {
        List<Object> sampleList = asList(sample);
        if (sampleList == null || sampleList.isEmpty() || values == null) {
            return values;
        }
        Object first = sampleList.get(0);
        if (first instanceof List<?> nested) {
            Object inner = nested.isEmpty() ? null : nested.get(0);
            return coerce(values, inner == null ? String.class : inner.getClass(), 2);
        }
        return coerce(values, first.getClass(), 1);
    }

    /** Convenience helper for storage boundary conversion of a JDBC-like list. */
    @SuppressWarnings("java:S1168") // null propagates SQL NULL through element coercion
    public static List<Object> stringsToElements(List<?> values, Class<?> elementType, int depth) {
        if (values == null) {
            return null;
        }
        return coerce(new ArrayList<>(values), elementType, depth);
    }

    public static List<String> elementsToStrings(List<?> values) {
        List<String> result = new ArrayList<>();
        if (values == null) {
            return result;
        }
        for (Object value : values) {
            result.add(value instanceof List<?> nested ? canonical(nested) : String.valueOf(value));
        }
        return result;
    }
}
