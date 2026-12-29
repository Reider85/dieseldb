package diesel.security.column;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * A masking policy over one table column (prompt4 #122, R3-036). The USING
 * expression supports the documented CASE WHEN form:
 * {@code case when current_user() = 'admin' then col else '***' end}.
 * Branches are evaluated in order against the projected row; when nothing
 * matches and no ELSE is present the value is masked with {@code ***}.
 */
public final class MaskingPolicy {

    public static final String POLICIES_TABLE = "DIESEL_MASKING_POLICIES";
    public static final String ID_COLUMN = "ID";
    public static final String POLICY_NAME_COLUMN = "POLICY_NAME";
    public static final String TABLE_NAME_COLUMN = "TABLE_NAME";
    public static final String COLUMN_NAME_COLUMN = "COLUMN_NAME";
    public static final String EXPRESSION_COLUMN = "EXPRESSION";

    public static final String DEFAULT_MASK = "***";

    private static final Pattern BRANCH = Pattern.compile(
            "(?is)\\s*WHEN\\s+(.+?)\\s+THEN\\s+(.+?)(?=\\s+WHEN\\s|\\s+ELSE\\s|$)");
    private static final Pattern ELSE_CLAUSE = Pattern.compile("(?is)^\\s*ELSE\\s+(.+)$");
    private static final Pattern COMPARISON = Pattern.compile("(?s)^(.+?)\\s*(<>|!=|=)\\s*(.+?)$");
    private static final Pattern CURRENT_USER = Pattern.compile(
            "(?i)^CURRENT_USER(?:\\s*\\(\\s*\\))?$");
    private static final Pattern NUMBER = Pattern.compile("^-?\\d+(?:\\.\\d+)?$");

    private record Branch(String condition, String replacement) {
    }

    private final String name;
    private final String table;
    private final String column;
    private final String expression;
    private final List<Branch> branches;
    private final String elseValue;

    public MaskingPolicy(String name, String table, String column, String expression) {
        if (name == null || name.isBlank() || table == null || table.isBlank()
                || column == null || column.isBlank() || expression == null) {
            throw new IllegalArgumentException("Masking policy requires name, table, column and USING expression");
        }
        this.name = name;
        this.table = table;
        this.column = column;
        this.expression = expression.trim();
        String upper = upper(this.expression);
        // Prompt 50 (java:S2259): Matcher.group() can return null.
        if (!upper.startsWith("CASE ") || !upper.endsWith("END")) {
            throw new IllegalArgumentException(
                    "Masking expression must be CASE WHEN ... THEN ... [ELSE ...] END");
        }
        String body = this.expression.substring(4, this.expression.length() - 3);
        List<Branch> parsed = new ArrayList<>();
        Matcher matcher = BRANCH.matcher(body);
        while (matcher.find()) {
            String condition = Objects.requireNonNull(matcher.group(1), "WHEN condition").trim();
            if (!COMPARISON.matcher(condition).matches()) {
                throw new IllegalArgumentException(
                        "Masking WHEN condition must be a single =, <> or != comparison: " + condition);
            }
            parsed.add(new Branch(condition,
                    Objects.requireNonNull(matcher.group(2), "THEN replacement").trim()));
        }
        if (parsed.isEmpty()) {
            throw new IllegalArgumentException("Masking expression requires at least one WHEN/THEN branch");
        }
        Matcher elseMatcher = ELSE_CLAUSE.matcher(body);
        this.branches = List.copyOf(parsed);
        this.elseValue = elseMatcher.matches()
                ? Objects.requireNonNull(elseMatcher.group(1), "ELSE replacement").trim() : null;
    }

    public String getName() {
        return name;
    }

    public String getTable() {
        return table;
    }

    public String getColumn() {
        return column;
    }

    public String getExpression() {
        return expression;
    }

    public String key() {
        return key(table, column, name);
    }

    public static String key(String table, String column, String name) {
        return upper(table) + '\u0000' + upper(column) + '\u0000' + upper(name);
    }

    public static String upper(String value) {
        return value == null ? "" : value.toUpperCase(Locale.ROOT);
    }

    public Map<String, Object> toRow() {
        Map<String, Object> row = new java.util.LinkedHashMap<>();
        row.put(ID_COLUMN, key());
        row.put(POLICY_NAME_COLUMN, name);
        row.put(TABLE_NAME_COLUMN, table);
        row.put(COLUMN_NAME_COLUMN, column);
        row.put(EXPRESSION_COLUMN, expression);
        return row;
    }

    public static MaskingPolicy fromRow(Map<String, Object> row) {
        Object name = row.get(POLICY_NAME_COLUMN);
        Object table = row.get(TABLE_NAME_COLUMN);
        Object column = row.get(COLUMN_NAME_COLUMN);
        Object expression = row.get(EXPRESSION_COLUMN);
        if (name == null || table == null || column == null || expression == null) {
            return null;
        }
        try {
            return new MaskingPolicy(String.valueOf(name), String.valueOf(table),
                    String.valueOf(column), String.valueOf(expression));
        } catch (IllegalArgumentException invalid) {
            return null;
        }
    }

    /** Returns the value to expose for this row and acting user. */
    public Object apply(Map<String, Object> row, String user) {
        for (Branch branch : branches) {
            if (matches(branch.condition(), row, user)) {
                return resolve(branch.replacement(), row, user);
            }
        }
        return elseValue == null ? DEFAULT_MASK : resolve(elseValue, row, user);
    }

    private boolean matches(String condition, Map<String, Object> row, String user) {
        Matcher matcher = COMPARISON.matcher(condition);
        if (!matcher.matches()) {
            return false;
        }
        Object left = resolve(matcher.group(1), row, user);
        Object right = resolve(matcher.group(3), row, user);
        boolean equal = sameValue(left, right);
        return "=".equals(matcher.group(2)) ? equal : !equal;
    }

    private Object resolve(String token, Map<String, Object> row, String user) {
        String value = token.trim();
        if (value.length() >= 2 && value.charAt(0) == '\'' && value.charAt(value.length() - 1) == '\'') {
            return value.substring(1, value.length() - 1).replace("''", "'");
        }
        if (CURRENT_USER.matcher(value).matches()) {
            return user == null ? "embedded" : user;
        }
        if ("NULL".equalsIgnoreCase(value)) {
            return null;
        }
        Object fromRow = rowValue(row, value);
        return fromRow != null ? fromRow : value;
    }

    private Object rowValue(Map<String, Object> row, String columnName) {
        String expected = upper(unqualify(columnName));
        for (Map.Entry<String, Object> entry : row.entrySet()) {
            if (expected.equals(upper(unqualify(entry.getKey())))) {
                return entry.getValue();
            }
        }
        return null;
    }

    private static String unqualify(String name) {
        String trimmed = name.trim();
        int dot = trimmed.lastIndexOf('.');
        return dot < 0 ? trimmed : trimmed.substring(dot + 1);
    }

    private static boolean sameValue(Object left, Object right) {
        if (left == null || right == null) {
            return left == right;
        }
        if (NUMBER.matcher(String.valueOf(left)).matches() && NUMBER.matcher(String.valueOf(right)).matches()) {
            return new java.math.BigDecimal(String.valueOf(left))
                    .compareTo(new java.math.BigDecimal(String.valueOf(right))) == 0;
        }
        return String.valueOf(left).equals(String.valueOf(right));
    }
}
