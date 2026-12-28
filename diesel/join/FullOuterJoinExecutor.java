package diesel.join;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.BiPredicate;

public final class FullOuterJoinExecutor {

    public enum OuterMode { NONE, LEFT, RIGHT, FULL }

    public record MatchedPair(Map<String, Object> probeRow, Map<String, Object> buildRow) {}

    public record Result(List<MatchedPair> matched, List<Map<String, Object>> unmatchedProbe,
                         List<Map<String, Object>> unmatchedBuild) {}

    private FullOuterJoinExecutor() {}

    public static Result execute(List<Map<String, Object>> buildRows, String buildColumnKey,
                                 List<Map<String, Object>> probeRows, String probeColumnKey,
                                 BiPredicate<Map<String, Object>, Map<String, Object>> matches,
                                 OuterMode mode) {
        boolean exhaustive = buildColumnKey == null || probeColumnKey == null;
        Map<Object, List<Map<String, Object>>> buildBuckets = exhaustive
                ? Map.of() : buildBuckets(buildRows, buildColumnKey);

        Set<Map<String, Object>> matchedBuild = Collections.newSetFromMap(new IdentityHashMap<>());
        Set<Map<String, Object>> matchedProbe = Collections.newSetFromMap(new IdentityHashMap<>());
        List<MatchedPair> matched = collectMatches(new MatchCollectorSpec(buildRows, probeRows,
                probeColumnKey, exhaustive, buildBuckets, matches, matchedBuild, matchedProbe));

        List<Map<String, Object>> unmatchedProbe = (mode == OuterMode.LEFT || mode == OuterMode.FULL)
                ? unmatchedRows(probeRows, matchedProbe) : new ArrayList<>();
        List<Map<String, Object>> unmatchedBuild = (mode == OuterMode.RIGHT || mode == OuterMode.FULL)
                ? unmatchedRows(buildRows, matchedBuild) : new ArrayList<>();
        return new Result(matched, unmatchedProbe, unmatchedBuild);
    }

    private static Map<Object, List<Map<String, Object>>> buildBuckets(
            List<Map<String, Object>> buildRows, String buildColumnKey) {
        Map<Object, List<Map<String, Object>>> buckets = new HashMap<>();
        for (Map<String, Object> row : buildRows) {
            Object key = row.get(buildColumnKey);
            if (key != null) {
                buckets.computeIfAbsent(key, ignored -> new ArrayList<>()).add(row);
            }
        }
        return buckets;
    }

    private record MatchCollectorSpec(List<Map<String, Object>> buildRows,
            List<Map<String, Object>> probeRows, String probeColumnKey, boolean exhaustive,
            Map<Object, List<Map<String, Object>>> buildBuckets,
            BiPredicate<Map<String, Object>, Map<String, Object>> matches,
            Set<Map<String, Object>> matchedBuild, Set<Map<String, Object>> matchedProbe) {
    }

    private static List<MatchedPair> collectMatches(MatchCollectorSpec args) {
        List<MatchedPair> matched = new ArrayList<>();
        for (Map<String, Object> probeRow : args.probeRows()) {
            Iterable<Map<String, Object>> candidates = candidatesFor(probeRow, args.buildRows(),
                    args.probeColumnKey(), args.exhaustive(), args.buildBuckets());
            for (Map<String, Object> buildRow : candidates) {
                if (args.matches().test(probeRow, buildRow)) {
                    matched.add(new MatchedPair(probeRow, buildRow));
                    args.matchedProbe().add(probeRow);
                    args.matchedBuild().add(buildRow);
                }
            }
        }
        return matched;
    }

    private static Iterable<Map<String, Object>> candidatesFor(
            Map<String, Object> probeRow, List<Map<String, Object>> buildRows,
            String probeColumnKey, boolean exhaustive,
            Map<Object, List<Map<String, Object>>> buildBuckets) {
        if (exhaustive) {
            return buildRows;
        }
        Object key = probeRow.get(probeColumnKey);
        List<Map<String, Object>> bucket = key == null ? null : buildBuckets.get(key);
        return bucket == null ? List.of() : bucket;
    }

    private static List<Map<String, Object>> unmatchedRows(
            List<Map<String, Object>> rows, Set<Map<String, Object>> matched) {
        List<Map<String, Object>> unmatched = new ArrayList<>();
        for (Map<String, Object> row : rows) {
            if (!matched.contains(row)) {
                unmatched.add(row);
            }
        }
        return unmatched;
    }
}
