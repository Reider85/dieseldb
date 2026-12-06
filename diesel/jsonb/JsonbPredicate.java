package diesel.jsonb;

import diesel.array.ArrayGinIndex;
import diesel.types.ArrayType;
import diesel.types.JsonbValue;

import java.io.Serializable;
import java.util.List;

public final class JsonbPredicate implements Serializable {
    private static final long serialVersionUID = 1L;

    public enum Kind {
        CONTAINS, KEY_EXISTS, EXTRACT_EQUALS, EXTRACT_TEXT_EQUALS,
        ARRAY_OVERLAP, ARRAY_CONTAINS, ARRAY_CONTAINED_BY,
        INET_SUBNET, INET_SUPERNET, INET_OVERLAP, BIT_MASK_EQUALS
    }

    private final Kind kind;
    private final String column;
    private final List<String> path;
    private final String literal;
    private final String operator;
    private final String expected;

    public JsonbPredicate(Kind kind, String column, List<String> path, String literal) {
        this(kind, column, path, literal, null, null);
    }

    public JsonbPredicate(Kind kind, String column, List<String> path, String literal,
                          String operator, String expected) {
        this.kind = kind;
        this.column = column;
        this.path = List.copyOf(path);
        this.literal = literal;
        this.operator = operator;
        this.expected = expected;
    }

    public Kind kind() {
        return kind;
    }

    public String column() {
        return column;
    }

    public List<String> path() {
        return path;
    }

    public String literal() {
        return literal;
    }

    public String operator() {
        return operator;
    }

    public String expected() {
        return expected;
    }

    public boolean matches(Object value) {
        if (kind == Kind.INET_SUBNET || kind == Kind.INET_SUPERNET || kind == Kind.INET_OVERLAP) {
            String text = String.valueOf(value);
            return switch (kind) {
                case INET_SUBNET -> diesel.types.InetType.contains(literal, text);
                case INET_SUPERNET -> diesel.types.InetType.contains(text, literal);
                case INET_OVERLAP -> diesel.types.InetType.overlaps(text, literal);
                default -> false;
            };
        }
        if (kind == Kind.BIT_MASK_EQUALS) {
            String left = diesel.types.BitType.parse(String.valueOf(value));
            String right = diesel.types.TypeOperatorSql.bitValue(literal);
            String result = switch (operator == null ? "" : operator) {
                case "&" -> diesel.types.BitType.and(left, right);
                case "|" -> diesel.types.BitType.or(left, right);
                case "#" -> diesel.types.BitType.xor(left, right);
                default -> null;
            };
            return result != null && result.equals(diesel.types.TypeOperatorSql.bitValue(expected));
        }
        if (kind == Kind.ARRAY_OVERLAP || kind == Kind.ARRAY_CONTAINS || kind == Kind.ARRAY_CONTAINED_BY) {
            List<Object> right = ArrayType.parse(literal);
            return switch (kind) {
                case ARRAY_OVERLAP -> ArrayType.overlaps(value, right);
                case ARRAY_CONTAINS -> ArrayType.contains(value, right);
                case ARRAY_CONTAINED_BY -> ArrayType.containedBy(value, right);
                default -> false;
            };
        }
        if (!(value instanceof CharSequence text)) {
            return false;
        }
        JsonbValue document;
        try {
            document = JsonbValue.parse(text.toString());
        } catch (IllegalArgumentException e) {
            return false;
        }
        return switch (kind) {
            case CONTAINS -> document.contains(JsonbValue.parse(literal));
            case KEY_EXISTS -> document.hasKey(path);
            case EXTRACT_EQUALS -> literal.equals(document.extract(path))
                    || JsonbValue.ofLiteral(literal).text().equals(document.extract(path));
            case EXTRACT_TEXT_EQUALS -> literal.equals(document.extractText(path));
            default -> false;
        };
    }

    public Object ginProbe() {
        if (kind == Kind.ARRAY_OVERLAP) {
            return new ArrayGinIndex.AnyProbe(ArrayType.parse(literal));
        }
        if (kind == Kind.ARRAY_CONTAINS) {
            return new ArrayGinIndex.AllProbe(ArrayType.parse(literal));
        }
        if (kind == Kind.ARRAY_CONTAINED_BY) {
            return null;
        }
        String joined = String.join(".", path);
        return switch (kind) {
            case CONTAINS -> JsonbValue.parse(literal);
            case KEY_EXISTS -> new JsonbGinIndex.KeyProbe(joined.isEmpty() ? literal : joined);
            case EXTRACT_EQUALS -> new JsonbGinIndex.TermProbe(joined + "=" + literal);
            case EXTRACT_TEXT_EQUALS -> new JsonbGinIndex.TermProbe(
                    joined + "=" + JsonbValue.ofLiteral(literal).text());
            default -> null;
        };
    }

    public String describe() {
        return column + " " + switch (kind) {
            case ARRAY_OVERLAP -> "&& " + literal;
            case ARRAY_CONTAINS -> "@> " + literal;
            case ARRAY_CONTAINED_BY -> "<@ " + literal;
            case CONTAINS -> "@> " + literal;
            case KEY_EXISTS -> "? " + literal;
            case EXTRACT_EQUALS -> "->" + literal + " = " + literal;
            case EXTRACT_TEXT_EQUALS -> "->>" + literal + " = " + literal;
            case INET_SUBNET -> "<< " + literal;
            case INET_SUPERNET -> ">> " + literal;
            case INET_OVERLAP -> "&& " + literal;
            case BIT_MASK_EQUALS -> operator + " " + literal + " = " + expected;
        };
    }
}
