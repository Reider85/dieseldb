package diesel.trigger;

import diesel.Database;
import diesel.Table;
import diesel.TriggerDmlBridge;
import diesel.expression.EvaluationContext;
import diesel.expression.Expression;
import diesel.expression.ExpressionParser;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** Fires row-level BEFORE triggers and applies their SELECT projections to NEW (prompt4 #97). */
public final class TriggerExecutor {
    private static final ThreadLocal<Boolean> IN_BODY = new ThreadLocal<>();
    private static final Pattern OLD_REFERENCE =
            Pattern.compile("(?i)\\bOLD\\.([A-Z_][A-Z0-9_]*)");
    private static final Pattern NEW_REFERENCE =
            Pattern.compile("(?i)\\bNEW\\.");
    private static final Pattern SELECT_ITEM =
            Pattern.compile("(?is)^\\s*(.*?)\\s+AS\\s+(\"?[A-Z_][A-Z0-9_]*\"?)\\s*$");

    private TriggerExecutor() {
        throw new AssertionError("Utility class, do not instantiate");
    }

    static boolean inBody() {
        return Boolean.TRUE.equals(IN_BODY.get());
    }

    static void runInBody(Runnable body) {
        Boolean previous = IN_BODY.get();
        IN_BODY.set(true);
        try {
            body.run();
        } finally {
            if (previous == null) {
                IN_BODY.remove();
            } else {
                IN_BODY.set(previous);
            }
        }
    }

    public static void fireInsert(Database database, Table table, Map<String, Object> row) {
        fire(database, table, Trigger.Event.INSERT, row, null);
    }

    public static Map<String, Object> fireUpdate(Database database, Table table,
                                                 Map<String, Object> current,
                                                 Map<String, Object> prospective) {
        return fire(database, table, Trigger.Event.UPDATE, prospective, current);
    }

    private static Map<String, Object> fire(Database database, Table table, Trigger.Event event,
                                            Map<String, Object> newRow, Map<String, Object> oldRow) {
        Map<String, Object> merged = new LinkedHashMap<>();
        if (Boolean.TRUE.equals(IN_BODY.get()) || database == null) {
            return merged;
        }
        for (Trigger trigger : database.getTriggerManager().forTable(table.getName())) {
            if (!trigger.firesOn(event) || trigger.getTiming() != Trigger.Timing.BEFORE
                    || trigger.isStatementLevel()) {
                continue;
            }
            String body = trigger.getBodySql().trim();
            String keyword = body.length() < 6 ? "" : body.substring(0, 6).toUpperCase(Locale.ROOT);
            if (keyword.equals("SELECT")) {
                merged.putAll(project(table, body.substring(6), newRow, oldRow));
            } else if (keyword.equals("INSERT") || keyword.equals("UPDATE") || keyword.equals("DELETE")) {
                runInBody(() -> database.executeQuery(body, null));
            } else {
                throw new IllegalArgumentException("Unsupported trigger body for " + trigger.getName()
                        + ": " + body);
            }
        }
        return merged;
    }

    private static Map<String, Object> project(Table table, String projectionText,
                                               Map<String, Object> newRow,
                                               Map<String, Object> oldRow) {
        Map<String, Class<?>> columnTypes = new LinkedHashMap<>(table.getColumnTypes());
        Map<String, Object> bindings = new LinkedHashMap<>(newRow);
        String projection = projectionText;
        if (oldRow != null) {
            Matcher matcher = OLD_REFERENCE.matcher(projection);
            StringBuffer rewritten = new StringBuffer();
            while (matcher.find()) {
                String column = resolveColumn(columnTypes, matcher.group(1));
                String bindingName = "OLD_" + column;
                columnTypes.put(bindingName, columnTypes.get(column));
                bindings.put(bindingName, oldRow.get(column));
                matcher.appendReplacement(rewritten, Matcher.quoteReplacement(bindingName));
            }
            matcher.appendTail(rewritten);
            projection = rewritten.toString();
        }
        projection = NEW_REFERENCE.matcher(projection).replaceAll("");

        Map<String, Object> merged = new LinkedHashMap<>();
        for (String item : splitTopLevel(projection)) {
            Matcher itemMatcher = SELECT_ITEM.matcher(item);
            if (!itemMatcher.matches()) {
                throw new IllegalArgumentException("Trigger SELECT projection requires AS alias: " + item);
            }
            String column = resolveColumn(columnTypes, unquote(itemMatcher.group(2)));
            Class<?> type = columnTypes.get(column);
            Expression expression = new ExpressionParser(columnTypes,
                    TriggerDmlBridge.defaultLiteralParser(), true)
                    .parse(itemMatcher.group(1).trim(), type);
            EvaluationContext context = new EvaluationContext(TriggerDmlBridge.currentUser(),
                    LocalDateTime::now,
                    name -> { throw new IllegalArgumentException("Unknown sequence in trigger body: " + name); });
            Object value = TriggerDmlBridge.coerceValue(
                    expression.evaluate(bindings, null, context), column, type);
            newRow.put(column, value);
            merged.put(column, value);
        }
        return merged;
    }

    private static String resolveColumn(Map<String, Class<?>> columnTypes, String name) {
        String candidate = unquote(name);
        for (String column : columnTypes.keySet()) {
            if (column.equalsIgnoreCase(candidate)) {
                return column;
            }
        }
        throw new IllegalArgumentException("Unknown column in trigger body: " + candidate);
    }

    private static String unquote(String name) {
        String trimmed = name.trim();
        if (trimmed.length() > 1 && trimmed.charAt(0) == '"' && trimmed.endsWith("\"")) {
            return trimmed.substring(1, trimmed.length() - 1);
        }
        return trimmed;
    }

    private static List<String> splitTopLevel(String text) {
        List<String> parts = new ArrayList<>();
        int depth = 0;
        boolean quoted = false;
        int start = 0;
        int i = 0;
        while (i < text.length()) {
            char current = text.charAt(i);
            if (current == '\'') {
                if (quoted && i + 1 < text.length() && text.charAt(i + 1) == '\'') {
                    i++;
                } else {
                    quoted = !quoted;
                }
            } else if (!quoted) {
                if (current == '(') {
                    depth++;
                } else if (current == ')') {
                    depth--;
                } else if (current == ',' && depth == 0) {
                    parts.add(text.substring(start, i));
                    start = i + 1;
                }
            }
            i++;
        }
        parts.add(text.substring(start));
        return parts;
    }
}
