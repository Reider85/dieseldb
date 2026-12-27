package diesel.function;

import diesel.ConfigLoader;
import diesel.Database;
import diesel.Table;
import diesel.expression.EvaluationContext;
import diesel.expression.Expression;
import diesel.expression.ExpressionParser;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;

public final class TableReturningFunction {
    public static final String GENERATE_SERIES = "generate_series";

    private static final ConcurrentHashMap<String, Expression> COMPILED = new ConcurrentHashMap<>();

    private TableReturningFunction() {
    }

    public static boolean isTableFunction(Database database, String name) {
        if (name == null) {
            return false;
        }
        if (name.equalsIgnoreCase(GENERATE_SERIES)) {
            return true;
        }
        if (database == null) {
            return false;
        }
        for (SqlFunction function : database.getFunctionRegistry().getAllFunctions()) {
            if (function.getName().equalsIgnoreCase(name) && function.isTableReturning()) {
                return true;
            }
        }
        return false;
    }

    public static Table materialize(Database database, String name, SqlFunction function,
                                    List<Object> arguments, String alias) {
        if (name.equalsIgnoreCase(GENERATE_SERIES)) {
            return generateSeries(database, arguments, alias);
        }
        if (function == null || !function.isTableReturning()) {
            throw new IllegalArgumentException("Function does not return TABLE: " + name);
        }
        List<Map<String, Object>> rows = evaluateBody(function, arguments);
        return buildTable(database, alias != null ? alias : name.toUpperCase(Locale.ROOT),
                function.getReturnColumns(), rows);
    }

    private static Table generateSeries(Database database, List<Object> arguments, String alias) {
        if (arguments.size() != 2 && arguments.size() != 3) {
            throw new IllegalArgumentException("generate_series expects 2 or 3 arguments, got " + arguments.size());
        }
        long start = number(arguments.get(0), "generate_series start");
        long stop = number(arguments.get(1), "generate_series stop");
        long step = arguments.size() == 3 ? number(arguments.get(2), "generate_series step") : 1L;
        if (step <= 0) {
            throw new IllegalArgumentException("generate_series step must be positive");
        }
        long maxRows = ConfigLoader.getInt("max.result.rows", 1_000_000);
        long count = step > 0 && stop >= start ? (stop - start) / step + 1 : 0;
        if (count > maxRows) {
            throw new IllegalArgumentException("generate_series would produce " + count
                    + " rows, limit is " + maxRows);
        }
        List<Map<String, Object>> rows = new ArrayList<>((int) Math.min(count, Integer.MAX_VALUE));
        for (long value = start; value <= stop; value += step) {
            Map<String, Object> row = new LinkedHashMap<>();
            row.put(GENERATE_SERIES, value);
            rows.add(row);
        }
        List<SqlFunction.ReturnColumn> columns = List.of(
                new SqlFunction.ReturnColumn(GENERATE_SERIES, Long.class));
        return buildTable(database, alias != null ? alias : GENERATE_SERIES.toUpperCase(Locale.ROOT),
                columns, rows);
    }

    private static long number(Object value, String label) {
        if (value instanceof Number number) {
            return number.longValue();
        }
        if (value instanceof CharSequence text) {
            try {
                return Long.parseLong(text.toString().trim());
            } catch (NumberFormatException e) {
                throw new IllegalArgumentException("Invalid " + label + ": " + value);
            }
        }
        throw new IllegalArgumentException("Invalid " + label + ": " + value);
    }

    private static Table buildTable(Database database, String tableName,
                                    List<SqlFunction.ReturnColumn> returnColumns,
                                    List<Map<String, Object>> rows) {
        List<String> columns = new ArrayList<>();
        Map<String, Class<?>> columnTypes = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        for (SqlFunction.ReturnColumn column : returnColumns) {
            columns.add(column.name());
            columnTypes.put(column.name(), column.type());
        }
        Table table = new Table(database, tableName, columns, columnTypes, null, null);
        for (Map<String, Object> source : rows) {
            table.addRow(coerceRow(returnColumns, source));
        }
        return table;
    }

    private static Map<String, Object> coerceRow(List<SqlFunction.ReturnColumn> returnColumns,
                                                 Map<String, Object> source) {
        Map<String, Object> row = new LinkedHashMap<>();
        for (SqlFunction.ReturnColumn column : returnColumns) {
            Object value = source.get(column.name());
            for (Map.Entry<String, Object> entry : source.entrySet()) {
                if (entry.getKey().equalsIgnoreCase(column.name())) {
                    value = entry.getValue();
                    break;
                }
            }
            row.put(column.name(), FunctionTypes.coerce(value, column.type()));
        }
        return row;
    }

    private static List<Map<String, Object>> evaluateBody(SqlFunction function, List<Object> arguments) {
        Map<String, Object> bindings = new LinkedHashMap<>();
        List<String> names = new ArrayList<>(function.getParameters().keySet());
        for (int i = 0; i < names.size() && i < arguments.size(); i++) {
            bindings.put(names.get(i), FunctionTypes.coerce(arguments.get(i), function.getParameters().get(names.get(i))));
        }
        List<Map<String, Object>> rows = new ArrayList<>();
        Set<String> seen = new LinkedHashSet<>();
        for (UnionPart segment : splitUnion(function.getBodySql())) {
            String text = stripSelect(segment.sql());
            List<String> expressions = splitTopLevel(text, ',');
            if (expressions.size() != function.getReturnColumns().size()) {
                throw new IllegalArgumentException("Table function " + function.getName()
                        + " body must project " + function.getReturnColumns().size() + " columns");
            }
            Map<String, Object> row = new LinkedHashMap<>();
            for (int i = 0; i < expressions.size(); i++) {
                SqlFunction.ReturnColumn column = function.getReturnColumns().get(i);
                String expressionText = expressions.get(i).trim();
                String key = function.key() + '\u0000' + expressionText + '\u0000'
                        + FunctionTypes.canonicalTypeName(column.type());
                Expression expression = COMPILED.computeIfAbsent(key, ignored ->
                        new ExpressionParser(function.getParameters(), DefaultArgument::parseLiteral, true)
                                .parse(expressionText, column.type()));
                Object value = expression.evaluate(bindings, null, EvaluationContext.EMPTY);
                row.put(column.name(), FunctionTypes.coerce(value, column.type()));
            }
            String signature = String.valueOf(row.values());
            if (segment.all() || seen.add(signature)) {
                rows.add(row);
            }
        }
        return rows;
    }

    private static String stripSelect(String text) {
        String result = text.trim();
        while (result.endsWith(";")) {
            result = result.substring(0, result.length() - 1).trim();
        }
        if (result.regionMatches(true, 0, "SELECT", 0, 6)) {
            result = result.substring(6).trim();
        }
        return result;
    }

    private record UnionPart(String sql, boolean all) {}

    private record UnionMarker(int nextIndex, boolean all) {}

    private static List<UnionPart> splitUnion(String text) {
        List<UnionPart> parts = new ArrayList<>();
        int depth = 0;
        boolean quoted = false;
        int start = 0;
        boolean unionAll = false;
        int i = 0;
        while (i < text.length()) {
            char c = text.charAt(i);
            if (c == '\'') {
                quoted = !quoted;
            } else if (!quoted && c == '(') {
                depth++;
            } else if (!quoted && c == ')') {
                depth--;
            } else if (isUnionBoundary(text, i, quoted, depth)) {
                addUnionPart(parts, text.substring(start, i).trim(), unionAll);
                UnionMarker marker = consumeUnion(text, i);
                unionAll = marker.all();
                i = marker.nextIndex() - 1;
                start = marker.nextIndex();
            }
            i++;
        }
        addUnionPart(parts, text.substring(start).trim(), unionAll);
        return parts;
    }

    private static boolean isUnionBoundary(String text, int index, boolean quoted, int depth) {
        return !quoted && depth == 0 && isWordAt(text, index, "UNION");
    }

    private static void addUnionPart(List<UnionPart> parts, String part, boolean unionAll) {
        if (!part.isEmpty()) {
            parts.add(new UnionPart(part, unionAll));
        }
    }

    private static UnionMarker consumeUnion(String text, int unionIndex) {
        int end = unionIndex + 5;
        while (end < text.length() && Character.isWhitespace(text.charAt(end))) {
            end++;
        }
        boolean unionAll = text.regionMatches(true, end, "ALL", 0, 3);
        if (unionAll) {
            end += 3;
        }
        return new UnionMarker(end, unionAll);
    }

    private static List<String> splitTopLevel(String text, char delimiter) {
        List<String> parts = new ArrayList<>();
        int depth = 0;
        boolean quoted = false;
        int start = 0;
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            if (c == '\'') {
                quoted = !quoted;
            } else if (!quoted && c == '(') {
                depth++;
            } else if (!quoted && c == ')') {
                depth--;
            } else if (!quoted && depth == 0 && c == delimiter) {
                parts.add(text.substring(start, i));
                start = i + 1;
            }
        }
        parts.add(text.substring(start));
        return parts;
    }

    private static boolean isWordAt(String text, int position, String word) {
        if (!text.regionMatches(true, position, word, 0, word.length())) {
            return false;
        }
        int before = position - 1;
        int after = position + word.length();
        boolean leftBoundary = before < 0 || !Character.isLetterOrDigit(text.charAt(before));
        boolean rightBoundary = after >= text.length() || !Character.isLetterOrDigit(text.charAt(after));
        return leftBoundary && rightBoundary;
    }

    public static void invalidate() {
        COMPILED.clear();
    }
}
