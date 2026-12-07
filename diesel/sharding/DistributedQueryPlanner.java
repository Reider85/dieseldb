package diesel.sharding;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public final class DistributedQueryPlanner {
    private static final Pattern EXPLAIN_PREFIX = Pattern.compile(
            "(?is)^\\s*EXPLAIN\\s+(?:ANALYZE\\s+)?(?:VERBOSE\\s+)?");
    private static final Pattern SELECT_PREFIX = Pattern.compile("(?is)^\\s*SELECT\\s+");
    private static final Pattern SIMPLE_COLUMN = Pattern.compile(
            "(?is)^\\s*\"?[A-Za-z_][A-Za-z0-9_]*\"?(?:\\.\"?[A-Za-z_][A-Za-z0-9_]*\"?)*\\s*$");
    private static final Pattern TRAILING_ALIAS = Pattern.compile(
            "(?is)^\\s*(.*?)\\s+(?:AS\\s+)?([A-Za-z_][A-Za-z0-9_]*)\\s*$");
    private static final Pattern GROUP_BY = Pattern.compile("(?is)\\bGROUP\\s+BY\\b");
    private static final List<String> TAIL_KEYWORDS = List.of(
            "HAVING", "ORDER BY", "LIMIT", "OFFSET");

    public static final class Plan {
        private final ShardRouter.Route route;
        private final boolean explain;
        private final String explainText;
        private final ResultMerger merger;

        private Plan(ShardRouter.Route route, boolean explain, String explainText, ResultMerger merger) {
            this.route = route;
            this.explain = explain;
            this.explainText = explainText;
            this.merger = merger;
        }

        public ShardRouter.Route route() {
            return route;
        }

        public String executeSql() {
            return route.primarySql();
        }

        public boolean isExplain() {
            return explain;
        }

        public String explainText() {
            return explainText;
        }

        public boolean hasMerger() {
            return merger != null;
        }

        public Object merge(List<Object> shardResults) {
            return merger.merge(shardResults);
        }
    }

    private static final class Analysis {
        private final List<DistributedAggregate> aggregates;
        private final List<ResultMerger.OutputColumn> outputColumns;
        private final List<String> rewrittenItems;
        private final List<String> groupByColumns;

        private Analysis(List<DistributedAggregate> aggregates,
                         List<ResultMerger.OutputColumn> outputColumns,
                         List<String> rewrittenItems, List<String> groupByColumns) {
            this.aggregates = aggregates;
            this.outputColumns = outputColumns;
            this.rewrittenItems = rewrittenItems;
            this.groupByColumns = groupByColumns;
        }
    }

    private record GroupItem(String expression, String column, String columnText, String resultKey) {
    }

    public static Plan plan(String rawSql, ShardMap shardMap) {
        ShardRouter.Route route = ShardRouter.plan(rawSql, shardMap);
        if (route == null) {
            return null;
        }
        String statement = stripExplain(rawSql);
        Analysis analysis = startsWithKeyword(statement, "SELECT") ? analyze(statement) : null;
        if (route.explain) {
            return new Plan(route, true, explainText(route, statement, analysis), null);
        }
        if (analysis == null || !route.fanOut) {
            return new Plan(route, false, "", null);
        }
        List<ShardRouter.Target> targets = new ArrayList<>();
        for (ShardRouter.Target target : route.targets) {
            int itemsStart = afterSelect(target.sql);
            int fromStart = itemsStart < 0 ? -1 : findTopLevel(target.sql, "FROM", itemsStart);
            if (itemsStart < 0 || fromStart < 0) {
                return new Plan(route, false, "", null);
            }
            String rewritten = target.sql.substring(0, itemsStart)
                    + String.join(", ", analysis.rewrittenItems)
                    + " " + target.sql.substring(fromStart);
            targets.add(new ShardRouter.Target(target.placement, rewritten));
        }
        ShardRouter.Route rewrittenRoute = new ShardRouter.Route(route.definition, route.keyValue,
                targets, true, false);
        return new Plan(rewrittenRoute, false, "",
                new ResultMerger(analysis.outputColumns));
    }

    private static String explainText(ShardRouter.Route route, String statement, Analysis analysis) {
        StringBuilder text = new StringBuilder(route.describe());
        String where = whereClause(statement);
        if (where != null) {
            text.append("\n  Push-down: ").append(where).append(" -> ")
                    .append(route.fanOut ? "all shards (fan-out)"
                            : "shard " + route.targets.get(0).placement.getShardId());
        }
        if (analysis != null) {
            for (DistributedAggregate aggregate : analysis.aggregates) {
                text.append("\n  Distributed aggregate: ").append(aggregate.describe())
                        .append(route.fanOut ? " -> partial per shard, coordinator merge"
                                : " -> single shard, no merge");
            }
            if (route.fanOut && !analysis.groupByColumns.isEmpty()) {
                text.append("\n  Group-by: ").append(String.join(", ", analysis.groupByColumns))
                        .append(" -> merged at coordinator");
            }
        }
        return text.toString();
    }

    private static Analysis analyze(String statement) {
        int itemsStart = afterSelect(statement);
        if (itemsStart < 0) {
            return null;
        }
        int fromStart = findTopLevel(statement, "FROM", itemsStart);
        if (fromStart < 0) {
            return null;
        }
        String itemsText = statement.substring(itemsStart, fromStart);
        if (Pattern.compile("(?i)\\bDISTINCT\\b").matcher(itemsText).find()) {
            return null;
        }
        List<String> items = splitTopLevel(itemsText);
        if (items.isEmpty()) {
            return null;
        }
        List<String> groupBy = groupByColumns(statement);
        List<DistributedAggregate> aggregates = new ArrayList<>();
        List<ResultMerger.OutputColumn> output = new ArrayList<>();
        List<String> rewritten = new ArrayList<>();
        int aggregateIndex = 0;
        for (String item : items) {
            DistributedAggregate aggregate = DistributedAggregate.parseItem(item, aggregateIndex);
            if (aggregate != null) {
                aggregateIndex++;
                aggregates.add(aggregate);
                output.add(new ResultMerger.OutputColumn(aggregate.resultKey(), null, aggregate));
                rewritten.addAll(aggregate.renderPartialItems());
                continue;
            }
            if (DistributedAggregate.containsAggregate(item)) {
                return null;
            }
            if (groupBy == null || groupBy.isEmpty()) {
                return null;
            }
            GroupItem group = parseGroupItem(item);
            if (group == null || !groupBy.contains(group.column())) {
                return null;
            }
            output.add(new ResultMerger.OutputColumn(group.resultKey(), group.columnText(), null));
            rewritten.add(group.expression());
        }
        if (aggregates.isEmpty()) {
            return null;
        }
        return new Analysis(aggregates, output, rewritten,
                groupBy == null ? List.of() : groupBy);
    }

    private static GroupItem parseGroupItem(String item) {
        Matcher aliasMatcher = TRAILING_ALIAS.matcher(item);
        String expression = aliasMatcher.matches() ? aliasMatcher.group(1).trim() : item.trim();
        String alias = aliasMatcher.matches() ? aliasMatcher.group(2) : null;
        if (!SIMPLE_COLUMN.matcher(expression).matches()) {
            return null;
        }
        String columnText = expression.replace("\"", "");
        int dot = columnText.lastIndexOf('.');
        if (dot >= 0) {
            columnText = columnText.substring(dot + 1);
        }
        String resultKey = alias != null ? alias : columnText;
        return new GroupItem(expression, columnText.toUpperCase(Locale.ROOT), columnText, resultKey);
    }

    private static List<String> groupByColumns(String statement) {
        Matcher matcher = GROUP_BY.matcher(statement);
        if (!matcher.find()) {
            return null;
        }
        int start = matcher.end();
        int end = tailStart(statement, start);
        String text = statement.substring(start, end).trim();
        if (text.isEmpty()) {
            return List.of();
        }
        List<String> columns = new ArrayList<>();
        for (String column : splitTopLevel(text)) {
            GroupItem item = parseGroupItem(column);
            if (item == null) {
                return null;
            }
            columns.add(item.column());
        }
        return columns;
    }

    private static String whereClause(String statement) {
        int where = findTopLevel(statement, "WHERE", 0);
        if (where < 0) {
            return null;
        }
        int end = tailStart(statement, where + "WHERE".length());
        String text = statement.substring(where, end).trim();
        while (text.endsWith(";")) {
            text = text.substring(0, text.length() - 1).trim();
        }
        return text.isEmpty() ? null : text;
    }

    private static int tailStart(String sql, int from) {
        int end = sql.length();
        for (String keyword : TAIL_KEYWORDS) {
            int found = findTopLevel(sql, keyword, from);
            if (found >= 0 && found < end) {
                end = found;
            }
        }
        return end;
    }

    private static int afterSelect(String sql) {
        Matcher matcher = SELECT_PREFIX.matcher(sql);
        return matcher.find() ? matcher.end() : -1;
    }

    private static int findTopLevel(String sql, String keyword, int from) {
        int depth = 0;
        boolean single = false;
        boolean quoted = false;
        for (int i = from; i <= sql.length() - keyword.length(); i++) {
            char c = sql.charAt(i);
            if (c == '\'' && !quoted) {
                if (single && i + 1 < sql.length() && sql.charAt(i + 1) == '\'') {
                    i++;
                    continue;
                }
                single = !single;
                continue;
            }
            if (c == '"' && !single) {
                quoted = !quoted;
                continue;
            }
            if (single || quoted) {
                continue;
            }
            if (c == '(') {
                depth++;
            } else if (c == ')') {
                depth--;
            } else if (depth == 0 && matchesKeyword(sql, i, keyword)) {
                return i;
            }
        }
        return -1;
    }

    private static boolean matchesKeyword(String sql, int index, String keyword) {
        if (!sql.regionMatches(true, index, keyword, 0, keyword.length())) {
            return false;
        }
        int after = index + keyword.length();
        return (index == 0 || !Character.isLetterOrDigit(sql.charAt(index - 1)))
                && (after == sql.length() || !Character.isLetterOrDigit(sql.charAt(after)));
    }

    private static List<String> splitTopLevel(String text) {
        List<String> parts = new ArrayList<>();
        int depth = 0;
        boolean single = false;
        boolean quoted = false;
        int start = 0;
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            if (c == '\'' && !quoted) {
                if (single && i + 1 < text.length() && text.charAt(i + 1) == '\'') {
                    i++;
                    continue;
                }
                single = !single;
            } else if (c == '"' && !single) {
                quoted = !quoted;
            } else if (!single && !quoted) {
                if (c == '(') {
                    depth++;
                } else if (c == ')') {
                    depth--;
                } else if (c == ',' && depth == 0) {
                    parts.add(text.substring(start, i).trim());
                    start = i + 1;
                }
            }
        }
        parts.add(text.substring(start).trim());
        return parts;
    }

    private static String stripExplain(String sql) {
        String statement = EXPLAIN_PREFIX.matcher(sql).replaceFirst("").trim();
        if (statement.endsWith(";")) {
            statement = statement.substring(0, statement.length() - 1).trim();
        }
        return statement;
    }

    private static boolean startsWithKeyword(String sql, String keyword) {
        return sql.regionMatches(true, 0, keyword, 0, keyword.length())
                && (sql.length() == keyword.length()
                        || !Character.isLetterOrDigit(sql.charAt(keyword.length())));
    }

    private DistributedQueryPlanner() {
    }
}
