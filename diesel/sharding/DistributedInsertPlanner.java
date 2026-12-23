package diesel.sharding;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Splits a multi-row INSERT into per-shard groups. Every group becomes a
 * participant of one distributed transaction, so a failure on any shard rolls
 * all shards back (prompt4 #115).
 */
public final class DistributedInsertPlanner {
    public record InsertWork(ShardPlacement placement, String sql) {
    }

    public static final class InsertPlan {
        private final ShardedTableDefinition definition;
        private final List<InsertWork> works;

        public InsertPlan(ShardedTableDefinition definition, List<InsertWork> works) {
            this.definition = definition;
            this.works = List.copyOf(works);
        }

        public ShardedTableDefinition definition() {
            return definition;
        }

        public List<InsertWork> works() {
            return works;
        }
    }

    private record DefinitionPlan(InsertPlan plan, boolean matched) {
    }

    public static InsertPlan plan(String rawSql, ShardMap shardMap) {
        if (rawSql == null || shardMap == null || shardMap.all().isEmpty()) {
            return null;
        }
        String sql = rawSql.trim();
        if (sql.endsWith(";")) {
            sql = sql.substring(0, sql.length() - 1).trim();
        }
        if (!sql.toUpperCase(Locale.ROOT).startsWith("INSERT")) {
            return null;
        }
        for (ShardedTableDefinition definition : shardMap.all()) {
            DefinitionPlan candidate = planForDefinition(sql, definition);
            if (candidate.matched()) {
                return candidate.plan();
            }
        }
        return null;
    }

    private static DefinitionPlan planForDefinition(String sql, ShardedTableDefinition definition) {
        Pattern pattern = Pattern.compile("(?is)^INSERT\\s+INTO\\s+\"?" + Pattern.quote(definition.getTableName())
                + "\"?\\s*\\(([^)]*)\\)\\s*VALUES\\s+(.+)$");
        Matcher matcher = pattern.matcher(sql);
        if (!matcher.find()) {
            return new DefinitionPlan(null, false);
        }
        String columnsText = matcher.group(1);
        int keyIndex = findKeyIndex(columnsText.split(","), definition);
        if (keyIndex < 0) {
            throw new IllegalArgumentException("INSERT into sharded table " + definition.getTableName()
                    + " requires sharding key " + definition.getShardKey());
        }
        List<String> tuples = splitTuples(matcher.group(2));
        if (tuples.size() < 2) {
            return new DefinitionPlan(null, true);
        }
        Map<Integer, List<String>> grouped = groupTuples(tuples, keyIndex, definition);
        if (grouped.size() < 2 && !definition.isBroadcast()) {
            return new DefinitionPlan(null, true);
        }
        return new DefinitionPlan(new InsertPlan(definition, buildWorks(grouped, columnsText, definition)), true);
    }

    private static int findKeyIndex(String[] columns, ShardedTableDefinition definition) {
        for (int i = 0; i < columns.length; i++) {
            if (columns[i].trim().replace("\"", "").equalsIgnoreCase(definition.getShardKey())) {
                return i;
            }
        }
        return -1;
    }

    private static Map<Integer, List<String>> groupTuples(List<String> tuples, int keyIndex,
                                                          ShardedTableDefinition definition) {
        Map<Integer, List<String>> grouped = new LinkedHashMap<>();
        if (definition.isBroadcast()) {
            grouped.put(0, new ArrayList<>(tuples));
            return grouped;
        }
        for (String tuple : tuples) {
            List<String> values = splitValues(tuple);
            if (keyIndex >= values.size()) {
                throw new IllegalArgumentException("Missing sharding key value in INSERT into "
                        + definition.getTableName());
            }
            ShardPlacement placement = definition.placementFor(parseLiteral(values.get(keyIndex).trim()));
            grouped.computeIfAbsent(placement.getShardId(), ignored -> new ArrayList<>()).add(tuple);
        }
        return grouped;
    }

    private static List<InsertWork> buildWorks(Map<Integer, List<String>> grouped, String columnsText,
                                               ShardedTableDefinition definition) {
        List<InsertWork> works = new ArrayList<>();
        for (Map.Entry<Integer, List<String>> group : grouped.entrySet()) {
            List<ShardPlacement> targets = definition.isBroadcast()
                    ? definition.getPlacements()
                    : List.of(ColocatedJoinChecker.placementFor(definition, group.getKey()));
            for (ShardPlacement placement : targets) {
                String rewritten = "INSERT INTO " + placement.getPhysicalTable() + " (" + columnsText
                        + ") VALUES " + String.join(", ", group.getValue());
                works.add(new InsertWork(placement, rewritten));
            }
        }
        return works;
    }

    private static List<String> splitTuples(String text) {
        List<String> tuples = new ArrayList<>();
        int depth = 0;
        boolean quoted = false;
        int start = -1;
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            if (c == '\'') {
                quoted = !quoted;
            } else if (quoted) {
                continue;
            } else if (c == '(') {
                if (depth == 0) {
                    start = i;
                }
                depth++;
            } else if (c == ')') {
                depth--;
                if (depth == 0 && start >= 0) {
                    tuples.add(text.substring(start, i + 1));
                    start = -1;
                }
            }
        }
        return tuples;
    }

    private static List<String> splitValues(String tuple) {
        String text = tuple.substring(1, tuple.length() - 1);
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

    private DistributedInsertPlanner() {
    }
}
