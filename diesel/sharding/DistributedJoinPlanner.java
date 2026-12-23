package diesel.sharding;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public final class DistributedJoinPlanner {
    private static final Pattern JOIN = Pattern.compile("(?i)\\bJOIN\\b");

    public static final class JoinPlan {
        private final List<ShardRouter.Target> targets;
        private final String explainText;
        private final boolean explain;
        private final String kind;

        public JoinPlan(List<ShardRouter.Target> targets, String explainText, boolean explain, String kind) {
            this.targets = List.copyOf(targets);
            this.explainText = explainText;
            this.explain = explain;
            this.kind = kind;
        }

        public List<ShardRouter.Target> targets() {
            return targets;
        }

        public boolean isExplain() {
            return explain;
        }

        public String explainText() {
            return explainText;
        }

        public String kind() {
            return kind;
        }

        public String executeSql() {
            return targets.get(0).sql;
        }
    }

    private record Reference(int position, ShardedTableDefinition definition) {
    }

    private record JoinTables(ShardedTableDefinition first, ShardedTableDefinition second,
                              ShardedTableDefinition fact, ShardedTableDefinition dimension,
                              boolean broadcast) {
        private boolean isValid(String joinKey) {
            if (broadcast) {
                return dimension == (first.isBroadcast() ? first : second);
            }
            return ColocatedJoinChecker.areColocated(first, second, joinKey);
        }
    }

    public static JoinPlan plan(String rawSql, ShardMap shardMap) {
        if (rawSql == null || shardMap == null || shardMap.all().isEmpty()) {
            return null;
        }
        String text = rawSql.trim();
        if (text.endsWith(";")) {
            text = text.substring(0, text.length() - 1).trim();
        }
        boolean explain = text.toUpperCase(Locale.ROOT).startsWith("EXPLAIN");
        String statement = explain ? ShardRouter.stripExplainForPlanner(text) : text;
        if (!statement.toUpperCase(Locale.ROOT).startsWith("SELECT") || !JOIN.matcher(statement).find()) {
            return null;
        }
        List<Reference> references = collectReferences(statement, shardMap.all());
        if (references.size() != 2) {
            return null;
        }
        references.sort(Comparator.comparingInt(Reference::position));
        ShardedTableDefinition first = references.get(0).definition();
        ShardedTableDefinition second = references.get(1).definition();
        ShardedTableDefinition fact = first.isBroadcast() ? second : first;
        ShardedTableDefinition dimension = first.isBroadcast() ? first : second;
        JoinTables tables = new JoinTables(first, second, fact, dimension,
                fact.isBroadcast() != dimension.isBroadcast());
        String[] columns = ColocatedJoinChecker.joinKeyColumns(statement);
        String joinKey = columns == null ? null
                : (columns[0].replace("\"", "") + "=" + columns[1].replace("\"", "")).toUpperCase(Locale.ROOT);
        if (!tables.isValid(joinKey)) {
            return null;
        }
        Object key = ShardRouter.extractShardKey(statement, fact.getShardKey());
        List<ShardRouter.Target> targets = buildTargets(explain, tables, statement, key);
        if (targets.isEmpty()) {
            return null;
        }
        String kind = tables.broadcast() ? "broadcast" : "co-located";
        String description = describeJoin(kind, tables, key);
        ShardRouter.Route route = new ShardRouter.Route(fact, key, targets, key == null, false);
        return new JoinPlan(targets, description + "\n" + route.describe(), explain, kind);
    }

    private static List<Reference> collectReferences(String statement,
                                                     Iterable<ShardedTableDefinition> definitions) {
        List<Reference> references = new ArrayList<>();
        for (ShardedTableDefinition definition : definitions) {
            Pattern reference = Pattern.compile("(?i)(?:\\bFROM|\\bJOIN)\\s+\"?" + Pattern.quote(definition.getTableName())
                    + "\"?(?=\\s|$|[,;])");
            Matcher matcher = reference.matcher(statement);
            if (matcher.find()) {
                references.add(new Reference(matcher.start(), definition));
            }
        }
        return references;
    }

    private static List<ShardRouter.Target> buildTargets(boolean explain, JoinTables tables,
                                                         String statement, Object key) {
        if (explain) {
            return explainTargets(tables.fact(), key);
        }
        if (tables.broadcast()) {
            return BroadcastJoinExecutor.targets(tables.fact(), tables.dimension(), statement, key);
        }
        boolean firstIsFact = tables.first() == tables.fact();
        return DistributedJoinExecutor.coLocatedTargets(
                firstIsFact ? tables.first() : tables.second(),
                firstIsFact ? tables.second() : tables.first(), statement, key);
    }

    private static String describeJoin(String kind, JoinTables tables, Object key) {
        return "  Distributed JOIN: " + kind + ", fact=" + tables.fact().getTableName()
                + ", joined=" + (tables.broadcast()
                        ? tables.dimension().getTableName() + " (broadcast)" : tables.second().getTableName())
                + ", shard key=" + tables.fact().getShardKey() + (key == null ? ", fan-out" : ", keyed")
                + (tables.broadcast() ? "" : ", no repartition");
    }

    private static List<ShardRouter.Target> explainTargets(ShardedTableDefinition fact, Object key) {
        List<ShardPlacement> placements = key == null ? fact.getPlacements() : List.of(fact.placementFor(key));
        List<ShardRouter.Target> targets = new ArrayList<>();
        for (ShardPlacement placement : placements) {
            targets.add(new ShardRouter.Target(placement, ""));
        }
        return targets;
    }

    private DistributedJoinPlanner() {
    }
}
