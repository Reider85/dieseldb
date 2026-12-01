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
        Map<Object, List<Map<String, Object>>> buildBuckets = new HashMap<>();
        if (!exhaustive) {
            for (Map<String, Object> row : buildRows) {
                Object key = row.get(buildColumnKey);
                if (key != null) {
                    buildBuckets.computeIfAbsent(key, ignored -> new ArrayList<>()).add(row);
                }
            }
        }

        Set<Map<String, Object>> matchedBuild = Collections.newSetFromMap(new IdentityHashMap<>());
        Set<Map<String, Object>> matchedProbe = Collections.newSetFromMap(new IdentityHashMap<>());
        List<MatchedPair> matched = new ArrayList<>();
        for (Map<String, Object> probeRow : probeRows) {
            Iterable<Map<String, Object>> candidates;
            if (exhaustive) {
                candidates = buildRows;
            } else {
                Object key = probeRow.get(probeColumnKey);
                List<Map<String, Object>> bucket = key == null ? null : buildBuckets.get(key);
                candidates = bucket == null ? List.of() : bucket;
            }
            for (Map<String, Object> buildRow : candidates) {
                if (matches.test(probeRow, buildRow)) {
                    matched.add(new MatchedPair(probeRow, buildRow));
                    matchedProbe.add(probeRow);
                    matchedBuild.add(buildRow);
                }
            }
        }

        List<Map<String, Object>> unmatchedProbe = new ArrayList<>();
        List<Map<String, Object>> unmatchedBuild = new ArrayList<>();
        if (mode == OuterMode.LEFT || mode == OuterMode.FULL) {
            for (Map<String, Object> row : probeRows) {
                if (!matchedProbe.contains(row)) {
                    unmatchedProbe.add(row);
                }
            }
        }
        if (mode == OuterMode.RIGHT || mode == OuterMode.FULL) {
            for (Map<String, Object> row : buildRows) {
                if (!matchedBuild.contains(row)) {
                    unmatchedBuild.add(row);
                }
            }
        }
        return new Result(matched, unmatchedProbe, unmatchedBuild);
    }
}
