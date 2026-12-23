package diesel.sharding;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public final class ShardRouter {
    private static final String QUOTED_NAME_BOUNDARY = "\"?(?=\\s|$|[,;])";
    private static final ThreadLocal<String> EXPLAIN_ROUTING = new ThreadLocal<>();

    public static void setExplainRouting(String text) {
        EXPLAIN_ROUTING.set(text);
    }

    public static void clearExplainRouting() {
        EXPLAIN_ROUTING.remove();
    }

    public static String currentExplainRouting() {
        return EXPLAIN_ROUTING.get();
    }

    public static final class Target {
        public final ShardPlacement placement;
        public final String sql;

        public Target(ShardPlacement placement, String sql) {
            this.placement = placement;
            this.sql = sql;
        }
    }

    public static final class Route {
        public final ShardedTableDefinition definition;
        public final Object keyValue;
        public final List<Target> targets;
        public final boolean fanOut;
        public final boolean explain;

        public Route(ShardedTableDefinition definition, Object keyValue, List<Target> targets,
                     boolean fanOut, boolean explain) {
            this.definition = definition;
            this.keyValue = keyValue;
            this.targets = List.copyOf(targets);
            this.fanOut = fanOut;
            this.explain = explain;
        }

        public String primarySql() {
            return targets.get(0).sql;
        }

        public String describe() {
            StringBuilder sb = new StringBuilder("  Shard routing: ");
            if (fanOut) {
                List<String> shards = new ArrayList<>();
                List<String> nodes = new ArrayList<>();
                for (Target target : targets) {
                    shards.add(String.valueOf(target.placement.getShardId()));
                    if (!nodes.contains(target.placement.getNodeId())) {
                        nodes.add(target.placement.getNodeId());
                    }
                }
                sb.append("fan-out=true, shards=").append(shards)
                        .append(", nodes=").append(nodes);
            } else {
                Target target = targets.get(0);
                sb.append("fan-out=false, shard=").append(target.placement.getShardId())
                        .append(", node=").append(target.placement.getNodeId())
                        .append(", table=").append(target.placement.getPhysicalTable());
            }
            sb.append(", key=").append(definition.getShardKey());
            if (keyValue != null) {
                sb.append('=').append(formatKey(keyValue));
            }
            return sb.toString();
        }

        private static String formatKey(Object value) {
            return value instanceof String text ? "'" + text.replace("'", "''") + "'" : String.valueOf(value);
        }
    }

    private enum StatementKind {
        SELECT, INSERT, UPDATE, DELETE
    }

    public static Route plan(String rawSql, ShardMap shardMap) {
        if (shardMap == null || shardMap.all().isEmpty() || rawSql == null) {
            return null;
        }
        String text = rawSql.trim();
        if (text.endsWith(";")) {
            text = text.substring(0, text.length() - 1).trim();
        }
        boolean explain = startsWithKeyword(text, "EXPLAIN");
        String statement = explain ? stripExplain(text) : text;
        StatementKind kind = statementKind(statement);
        if (kind == null || (explain && kind != StatementKind.SELECT)) {
            return null;
        }

        ShardedTableDefinition definition = findDefinition(statement, shardMap.all());
        if (definition == null) {
            return null;
        }
        if (hasJoinOn(statement, definition.getTableName())) {
            throw new UnsupportedOperationException(
                    "JOIN over sharded table " + definition.getTableName() + " is not supported yet");
        }

        Object key = resolveKey(statement, definition, kind);
        List<Target> targets = buildTargets(statement, definition, key, explain);
        return new Route(definition, key, targets, key == null, explain);
    }

    private static StatementKind statementKind(String statement) {
        if (startsWithKeyword(statement, "SELECT")) {
            return StatementKind.SELECT;
        }
        if (startsWithKeyword(statement, "INSERT")) {
            return StatementKind.INSERT;
        }
        if (startsWithKeyword(statement, "UPDATE")) {
            return StatementKind.UPDATE;
        }
        if (startsWithKeyword(statement, "DELETE")) {
            return StatementKind.DELETE;
        }
        return null;
    }

    private static Object resolveKey(String statement, ShardedTableDefinition definition,
                                     StatementKind kind) {
        Object key = extractKey(statement, definition.getShardKey());
        if (key == null && kind == StatementKind.INSERT) {
            key = extractInsertKey(statement, definition);
        }
        if (key == null && kind == StatementKind.INSERT) {
            throw new IllegalArgumentException("INSERT into sharded table " + definition.getTableName()
                    + " requires sharding key " + definition.getShardKey());
        }
        if (definition.isBroadcast()
                && (kind == StatementKind.INSERT || kind == StatementKind.UPDATE
                        || kind == StatementKind.DELETE)) {
            key = null;
        }
        return key;
    }

    private static List<Target> buildTargets(String statement, ShardedTableDefinition definition,
                                             Object key, boolean explain) {
        if (key == null) {
            List<Target> targets = new ArrayList<>();
            for (ShardPlacement placement : definition.getPlacements()) {
                targets.add(new Target(placement, targetSql(statement, definition, placement, explain)));
            }
            return targets;
        }
        ShardPlacement placement = definition.placementFor(key);
        return List.of(new Target(placement, targetSql(statement, definition, placement, explain)));
    }

    private static String targetSql(String statement, ShardedTableDefinition definition,
                                    ShardPlacement placement, boolean explain) {
        return explain ? statement
                : rewrite(statement, definition.getTableName(), placement.getPhysicalTable());
    }

    private static boolean startsWithKeyword(String sql, String keyword) {
        String upper = sql.toUpperCase(Locale.ROOT).trim();
        return upper.startsWith(keyword) && (upper.length() == keyword.length()
                || !Character.isLetterOrDigit(upper.charAt(keyword.length())));
    }

    public static String stripExplainForPlanner(String sql) {
        return stripExplain(sql);
    }

    private static String stripExplain(String sql) {
        String rest = sql.substring("EXPLAIN".length()).trim();
        if (rest.toUpperCase(Locale.ROOT).startsWith("ANALYZE")) {
            rest = rest.substring("ANALYZE".length()).trim();
        }
        if (rest.toUpperCase(Locale.ROOT).startsWith("VERBOSE")) {
            rest = rest.substring("VERBOSE".length()).trim();
        }
        return rest;
    }

    private static ShardedTableDefinition findDefinition(String sql,
                                                         Iterable<ShardedTableDefinition> definitions) {
        for (ShardedTableDefinition definition : definitions) {
            String reference = "(?i)(?:\\bFROM|\\bINTO|\\bUPDATE)\\s+\"?"
                    + Pattern.quote(definition.getTableName()) + QUOTED_NAME_BOUNDARY;
            if (Pattern.compile(reference).matcher(sql).find()) {
                return definition;
            }
        }
        return null;
    }

    private static boolean hasJoinOn(String sql, String tableName) {
        String pattern = "(?i)\\bJOIN\\s+\"?" + Pattern.quote(tableName) + QUOTED_NAME_BOUNDARY;
        return Pattern.compile(pattern).matcher(sql).find();
    }

    public static Object extractShardKey(String sql, String column) {
        return extractKey(sql, column);
    }

    private static Object extractKey(String sql, String column) {
        String pattern = "(?i)(?:\\w+\\.)?\"?" + Pattern.quote(column)
                + "\"?\\s*=\\s*('(?:''|[^'])*'|[-+]?\\d+(?:\\.\\d+)?)";
        Matcher matcher = Pattern.compile(pattern).matcher(sql);
        return matcher.find() ? parseLiteral(matcher.group(1)) : null;
    }

    private static Object extractInsertKey(String sql, ShardedTableDefinition definition) {
        String pattern = "(?is)^INSERT\\s+INTO\\s+\"?" + Pattern.quote(definition.getTableName())
                + "\"?\\s*\\(([^)]*)\\)\\s*VALUES\\s*\\((.*)\\)\\s*(?:ON\\s+CONFLICT.*)?$";
        Matcher matcher = Pattern.compile(pattern).matcher(sql);
        if (!matcher.find()) {
            return null;
        }
        String[] columns = matcher.group(1).split(",");
        int index = -1;
        for (int i = 0; i < columns.length; i++) {
            if (columns[i].trim().replace("\"", "").equalsIgnoreCase(definition.getShardKey())) {
                index = i;
                break;
            }
        }
        if (index < 0) {
            return null;
        }
        List<String> values = splitValues(matcher.group(2));
        return index < values.size() ? parseLiteral(values.get(index).trim()) : null;
    }

    private static List<String> splitValues(String text) {
        List<String> values = new ArrayList<>();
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
            } else if (!quoted && depth == 0 && c == ',') {
                values.add(text.substring(start, i));
                start = i + 1;
            }
        }
        values.add(text.substring(start));
        return values;
    }

    private static Object parseLiteral(String literal) {
        if (literal.startsWith("'")) {
            return literal.substring(1, literal.length() - 1).replace("''", "'");
        }
        if (literal.indexOf('.') >= 0) {
            return Double.valueOf(literal);
        }
        return Long.valueOf(literal);
    }

    private static String rewrite(String sql, String logicalTable, String physicalTable) {
        String reference = "(?i)(\\b(?:FROM|INTO|UPDATE)\\s+)\"?"
                + Pattern.quote(logicalTable) + QUOTED_NAME_BOUNDARY;
        Matcher matcher = Pattern.compile(reference).matcher(sql);
        if (!matcher.find()) {
            throw new IllegalArgumentException("Cannot route sharded query: " + sql);
        }
        return matcher.replaceFirst(Matcher.quoteReplacement(matcher.group(1) + physicalTable));
    }

    private ShardRouter() {
    }
}
