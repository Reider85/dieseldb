package diesel.array;

import diesel.SqlLexer;

import java.util.List;
import java.util.Locale;
import java.util.regex.Pattern;

/** Regexes and helpers for SQL ARRAY operators. */
public final class ArraySql {
    private static final String IDENT = "[\\w.\"]+";
    // Possessive main branch avoids stack overflow on long inputs (S5998)
    // and the fallback preserves literals ending with a backslash before the closing quote
    private static final String LITERAL = "(?:'(?:''|\\\\.|[^'])*+'|'[^']*\\\\')";

    private static final String ARRAY_OP_PREFIX = "(?i)(?<![\\w.\"])(";
    private static final String ARRAY_OP_CLOSE = ")";

    public static final Pattern OVERLAP_CONDITION = Pattern.compile(
            ARRAY_OP_PREFIX + IDENT + ")\\s*&&\\s*(" + LITERAL + ARRAY_OP_CLOSE);
    public static final Pattern CONTAINS_CONDITION = Pattern.compile(
            ARRAY_OP_PREFIX + IDENT + ")\\s*@>\\s*(" + LITERAL + ARRAY_OP_CLOSE);
    public static final Pattern CONTAINED_BY_CONDITION = Pattern.compile(
            ARRAY_OP_PREFIX + IDENT + ")\\s*<@\\s*(" + LITERAL + ARRAY_OP_CLOSE);
    public static final Pattern CONCAT_ITEM = Pattern.compile(
            "(?i)^\\s*(" + IDENT + ")\\s*\\|\\|\\s*(" + LITERAL + ")\\s*(?:AS\\s+(" + IDENT + "))?\\s*$");

    private ArraySql() {
        throw new AssertionError("No instances");
    }

    public static String unescape(String literal) {
        return SqlLexer.extractStringLiteral(literal);
    }

    public static String normalizeColumn(String column) {
        String unquoted = column.replace("\"", "");
        int dot = unquoted.lastIndexOf('.');
        return (dot >= 0 ? unquoted.substring(dot + 1) : unquoted).toUpperCase(Locale.ROOT);
    }

    public static List<Object> literalArray(String literal) {
        return diesel.types.ArrayType.parse(unescape(literal));
    }
}
