package diesel.benchmarks.tpch;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Normalizes, sorts and compares engine rows against the computed reference. */
public final class TpcHResultsVerifier {

    private TpcHResultsVerifier() {
    }

    public static List<String> normalize(List<Map<String, Object>> rows) {
        return normalize(rows, List.of());
    }

    public static List<String> normalize(List<Map<String, Object>> rows, List<String> columnOrder) {
        List<String> normalized = new ArrayList<>(rows.size());
        for (Map<String, Object> row : rows) {
            List<String> cells = new ArrayList<>(columnOrder.isEmpty() ? row.size() : columnOrder.size());
            if (columnOrder.isEmpty()) {
                for (Object value : row.values()) {
                    cells.add(cell(value));
                }
            } else {
                for (String column : columnOrder) {
                    cells.add(cell(value(row, column)));
                }
            }
            normalized.add(String.join("|", cells));
        }
        return normalized;
    }

    private static Object value(Map<String, Object> row, String column) {
        Object direct = row.get(column);
        if (direct != null) {
            return direct;
        }
        for (Map.Entry<String, Object> entry : row.entrySet()) {
            String key = entry.getKey();
            int dot = key.lastIndexOf('.');
            String bare = dot < 0 ? key : key.substring(dot + 1);
            if (bare.equalsIgnoreCase(column)) {
                return entry.getValue();
            }
        }
        return null;
    }

    public static void verify(int queryNumber, List<Map<String, Object>> engineRows,
                              Map<Integer, List<String>> reference) {
        List<String> expected = new ArrayList<>(
                reference.getOrDefault(queryNumber, List.of()));
        List<String> actual = normalize(engineRows, TpcHQueries.outputColumns(queryNumber));
        Collections.sort(expected);
        Collections.sort(actual);
        if (!expected.equals(actual)) {
            throw new AssertionError("TPC-H Q" + queryNumber + " mismatch: expected "
                    + expected.size() + " rows, got " + actual.size()
                    + "; missing=" + preview(difference(expected, actual))
                    + "; unexpected=" + preview(difference(actual, expected)));
        }
    }

    public static int countMatching(int queryNumber, List<Map<String, Object>> engineRows,
                                    Map<Integer, List<String>> reference) {
        Set<String> expected = new HashSet<>(
                reference.getOrDefault(queryNumber, List.of()));
        int matches = 0;
        for (String row : normalize(engineRows)) {
            if (expected.contains(row)) {
                matches++;
            }
        }
        return matches;
    }

    private static String cell(Object value) {
        if (value == null) {
            return "0.00";
        }
        if (value instanceof String text) {
            return text;
        }
        if (value instanceof LocalDate date) {
            return date.toString();
        }
        if (value instanceof Number number) {
            return new BigDecimal(number.toString())
                    .setScale(2, RoundingMode.HALF_UP).toPlainString();
        }
        return value.toString();
    }

    private static List<String> difference(List<String> from, List<String> against) {
        Set<String> other = new HashSet<>(against);
        List<String> diff = new ArrayList<>();
        for (String row : from) {
            if (!other.contains(row)) {
                diff.add(row);
            }
        }
        return diff;
    }

    private static String preview(List<String> rows) {
        int limit = Math.min(5, rows.size());
        return rows.subList(0, limit) + (rows.size() > limit ? "..." : "");
    }
}
