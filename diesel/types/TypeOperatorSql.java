package diesel.types;

import java.util.Locale;
import java.util.regex.Pattern;

/** Regexes and helpers for SQL INET/CIDR and BIT operators (prompt 4 #109). */
public final class TypeOperatorSql {
    private static final String IDENT = "[\\w.\"]+";
    private static final String STRING = "'(?:''|[^'])*'";
    private static final String BIT_VALUE = "(?i:B\\s*'(?:[01]*)'|'(?:[01]*)+')";
    private static final String ALIAS = "(?:AS\\s+(?<alias>[\"]?[\\w]+[\"]?))?";
    private static final String CLOSE_PAREN_WS = ")\\s*";
    private static final String OPTIONAL_SEMICOLON_END = "\\s*;?\\s*$";

    public static final Pattern INET_SCALAR = Pattern.compile(
            "(?is)^\\s*SELECT\\s+(?<left>" + STRING + ")\\s*(?<op><<|>>|&&)\\s*(?<right>"
                    + STRING + CLOSE_PAREN_WS + ALIAS + OPTIONAL_SEMICOLON_END);
    public static final Pattern BIT_SCALAR = Pattern.compile(
            "(?is)^\\s*SELECT\\s+(?<left>" + BIT_VALUE + ")\\s*(?<op>[&|#])\\s*(?<right>"
                    + BIT_VALUE + CLOSE_PAREN_WS + ALIAS + OPTIONAL_SEMICOLON_END);
    public static final Pattern BIT_NOT_SCALAR = Pattern.compile(
            "(?is)^\\s*SELECT\\s*~\\s*(?<value>" + BIT_VALUE + CLOSE_PAREN_WS + ALIAS + OPTIONAL_SEMICOLON_END);

    public static final Pattern INET_CONDITION = Pattern.compile(
            "(?i)(?<![\\w.\"])(?<column>" + IDENT + ")\\s*(?<op><<|>>|&&)\\s*(?<literal>" + STRING + ")");
    public static final Pattern BIT_CONDITION = Pattern.compile(
            "(?i)(?<![\\w.\"])(?<column>" + IDENT + ")\\s*(?<op>[&|#])\\s*(?<literal>" + BIT_VALUE
                    + ")\\s*=\\s*(?<expected>" + BIT_VALUE + ")");

    public static final Pattern INET_PROJECTION_ITEM = Pattern.compile(
            "(?i)^\\s*(?<column>" + IDENT + ")\\s*(?<op><<|>>|&&)\\s*(?<literal>" + STRING + CLOSE_PAREN_WS
                    + "(?:AS\\s+(?<alias>[\"]?[\\w]+[\"]?))?\\s*$");
    public static final Pattern BIT_PROJECTION_ITEM = Pattern.compile(
            "(?is)^\\s*(?<column>" + IDENT + ")\\s*(?<op>[&|#])\\s*(?<literal>" + BIT_VALUE + CLOSE_PAREN_WS
                    + "(?:AS\\s+(?<alias>[\"]?[\\w]+[\"]?))?\\s*$");
    public static final Pattern BIT_NOT_PROJECTION_ITEM = Pattern.compile(
            "(?is)^\\s*~\\s*(?<column>" + IDENT + ")\\s*(?:AS\\s+(?<alias>[\"]?[\\w]+[\"]?))?\\s*$");

    private TypeOperatorSql() {
        throw new AssertionError("No instances");
    }

    public static String normalizeColumn(String column) {
        String unquoted = column.replace("\"", "");
        int dot = unquoted.lastIndexOf('.');
        return (dot >= 0 ? unquoted.substring(dot + 1) : unquoted).toUpperCase(Locale.ROOT);
    }

    public static String unescape(String literal) {
        String text = literal.trim();
        if (text.length() >= 2 && text.charAt(0) == '\'' && text.charAt(text.length() - 1) == '\'') {
            return text.substring(1, text.length() - 1).replace("''", "'");
        }
        return text;
    }

    public static String bitValue(String literal) {
        return BitType.parse(unescape(literal));
    }
}
