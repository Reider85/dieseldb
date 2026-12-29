package diesel.jsonb;

import diesel.SqlLexer;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.regex.Pattern;

public final class JsonbSql {

    private static final String ARG_SEPARATOR_PATTERN = ")\\s*,\\s*(";
    private static final String IDENT_START_PREFIX = "(?i)(?<![\\w.\"])(";
    private static final String OPTIONAL_ALIAS_TAIL = "))?\\s*$";

    private static final String IDENT = "[\\w.\"]+";
    // Possessive main branch avoids stack overflow on long inputs (S5998)
    // and the fallback preserves literals ending with a backslash before the closing quote
    private static final String LITERAL = "(?:'(?:''|\\\\.|[^'])*+'|'[^']*\\\\')";

    public static final Pattern UUID_FUNCTION_ITEM = Pattern.compile(
            "(?i)^\\s*(GEN_RANDOM_UUID_V7|GEN_RANDOM_UUID|UUIDV7)\\s*\\(\\s*\\)\\s*(?:AS\\s+(" + IDENT + OPTIONAL_ALIAS_TAIL);
    public static final Pattern EXTRACT_ITEM = Pattern.compile(
            "(?i)^\\s*(" + IDENT + ")\\s*(->>|->)\\s*(" + LITERAL + ")\\s*(?:AS\\s+(" + IDENT + OPTIONAL_ALIAS_TAIL);
    public static final Pattern JSONB_SET_ITEM = Pattern.compile(
            "(?i)^\\s*jsonb_set\\s*\\(\\s*(" + IDENT + ARG_SEPARATOR_PATTERN + LITERAL + ARG_SEPARATOR_PATTERN
                    + LITERAL + ")\\s*\\)\\s*(?:AS\\s+(" + IDENT + OPTIONAL_ALIAS_TAIL);
    public static final Pattern HAS_KEY_ITEM = Pattern.compile(
            "(?i)^\\s*jsonb_has_key\\s*\\(\\s*(" + IDENT + ARG_SEPARATOR_PATTERN + LITERAL + ")\\s*\\)\\s*(?:AS\\s+("
                    + IDENT + OPTIONAL_ALIAS_TAIL);
    public static final Pattern CONTAINS_CONDITION = Pattern.compile(
            IDENT_START_PREFIX + IDENT + ")\\s*@>\\s*(" + LITERAL + ")");
    public static final Pattern KEY_EXISTS_CONDITION = Pattern.compile(
            IDENT_START_PREFIX + IDENT + ")\\s*\\?\\s*(" + LITERAL + ")");
    public static final Pattern EXTRACT_CONDITION = Pattern.compile(
            IDENT_START_PREFIX + IDENT + ")\\s*(->>|->)\\s*(" + LITERAL + ")\\s*(=|!=|<>|<|>)\\s*(" + LITERAL + ")");

    private JsonbSql() {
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

    public static List<String> parsePath(String literal) {
        String text = unescape(literal).trim();
        if (text.startsWith("{") && text.endsWith("}")) {
            text = text.substring(1, text.length() - 1);
        }
        List<String> path = new ArrayList<>();
        if (text.isEmpty()) {
            return path;
        }
        for (String segment : text.split(",", -1)) {
            String clean = segment.trim().replace("\"", "");
            if (!clean.isEmpty()) {
                path.add(clean);
            }
        }
        return path;
    }
}
