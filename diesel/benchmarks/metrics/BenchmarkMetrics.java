package diesel.benchmarks.metrics;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

/** Append-only history of certification benchmark metrics (one row per measurement). */
public final class BenchmarkMetrics {

    public static final String HEADER =
            "timestamp,workload,scenario,metric,value,unit,source,commit,detail";
    public static final String SOURCE_DIESEL = "diesel";
    public static final String SOURCE_POSTGRES = "postgresql16";
    public static final String SOURCE_MYSQL = "mysql8";
    public static final String SOURCE_CLICKHOUSE = "clickhouse";

    public record Entry(String timestamp, String workload, String scenario, String metric,
                        double value, String unit, String source, String commit, String detail) {

        public String toCsv() {
            return String.join(",", quote(timestamp), quote(workload), quote(scenario), quote(metric),
                    String.format(Locale.ROOT, "%.3f", value), quote(unit), quote(source),
                    quote(commit), quote(detail));
        }

        public static Entry fromCsv(String line) {
            String[] cells = split(line);
            if (cells.length != 9) {
                throw new IllegalArgumentException("Invalid metric row: " + line);
            }
            return new Entry(unquote(cells[0]), unquote(cells[1]), unquote(cells[2]), unquote(cells[3]),
                    Double.parseDouble(cells[4]), unquote(cells[5]), unquote(cells[6]),
                    unquote(cells[7]), unquote(cells[8]));
        }
    }

    private BenchmarkMetrics() {
    }

    public static void append(Path csv, Entry entry) throws IOException {
        Path parent = csv.toAbsolutePath().getParent();
        if (parent != null) {
            Files.createDirectories(parent);
        }
        boolean empty = !Files.exists(csv) || Files.size(csv) == 0;
        String line = entry.toCsv() + System.lineSeparator();
        Files.writeString(csv, (empty ? HEADER + System.lineSeparator() : "") + line,
                StandardCharsets.UTF_8,
                java.nio.file.StandardOpenOption.CREATE,
                java.nio.file.StandardOpenOption.APPEND);
    }

    public static List<Entry> read(Path csv) throws IOException {
        if (!Files.exists(csv)) {
            return List.of();
        }
        List<Entry> entries = new ArrayList<>();
        for (String line : Files.readAllLines(csv, StandardCharsets.UTF_8)) {
            if (line.isBlank() || line.startsWith("timestamp,")) {
                continue;
            }
            entries.add(Entry.fromCsv(line));
        }
        return entries;
    }

    /** Latest recorded value for the given metric, or {@link Double#NaN} when absent. */
    public static double baseline(List<Entry> entries, String workload, String scenario,
                                  String metric, String source) {
        for (int i = entries.size() - 1; i >= 0; i--) {
            Entry e = entries.get(i);
            if (workload.equals(e.workload()) && scenario.equals(e.scenario())
                    && metric.equals(e.metric()) && source.equals(e.source())) {
                return e.value();
            }
        }
        return Double.NaN;
    }

    /** True when {@code current} degraded by more than {@code threshold} fraction. */
    public static boolean isRegression(String metric, double baseline, double current, double threshold) {
        if (!Double.isFinite(baseline) || baseline <= 0 || !Double.isFinite(current)) {
            return false;
        }
        boolean lowerIsBetter = metric.contains("tpmC") || metric.contains("throughput")
                || metric.contains("qps");
        return lowerIsBetter
                ? current < baseline * (1 - threshold)
                : current > baseline * (1 + threshold);
    }

    private static String quote(String value) {
        String safe = value == null ? "" : value;
        return "\"" + safe.replace("\"", "\"\"") + "\"";
    }

    private static String unquote(String value) {
        String trimmed = value.trim();
        if (trimmed.startsWith("\"") && trimmed.endsWith("\"") && trimmed.length() >= 2) {
            return trimmed.substring(1, trimmed.length() - 1).replace("\"\"", "\"");
        }
        return trimmed;
    }

    private static String[] split(String line) {
        List<String> cells = new ArrayList<>();
        StringBuilder cell = new StringBuilder();
        boolean quoted = false;
        int i = 0;
        while (i < line.length()) {
            char c = line.charAt(i);
            if (c == '"') {
                if (quoted && i + 1 < line.length() && line.charAt(i + 1) == '"') {
                    cell.append('"');
                    i++;
                } else {
                    quoted = !quoted;
                }
            } else if (c == ',' && !quoted) {
                cells.add(cell.toString());
                cell.setLength(0);
            } else {
                cell.append(c);
            }
            i++;
        }
        cells.add(cell.toString());
        return cells.toArray(String[]::new);
    }

    public static String now() {
        return java.time.Instant.now().toString();
    }
}
