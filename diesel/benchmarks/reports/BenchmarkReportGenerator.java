package diesel.benchmarks.reports;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import diesel.benchmarks.metrics.BenchmarkMetrics;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Generates the public markdown benchmark reports from the recorded CSV/JSON artifacts. */
public final class BenchmarkReportGenerator {

    private static final List<String> ENGINES = List.of(
            BenchmarkMetrics.SOURCE_DIESEL, BenchmarkMetrics.SOURCE_POSTGRES,
            BenchmarkMetrics.SOURCE_MYSQL, BenchmarkMetrics.SOURCE_CLICKHOUSE);

    private BenchmarkReportGenerator() {
    }

    public static void generate(Path history, Path comparison, Path docsDir, String scenario)
            throws IOException {
        Files.createDirectories(docsDir);
        List<BenchmarkMetrics.Entry> entries = BenchmarkMetrics.read(history);
        Map<String, Map<Integer, Double>> latency = new LinkedHashMap<>();
        Map<String, Map<Integer, Integer>> rows = new LinkedHashMap<>();
        Map<String, Boolean> matches = new LinkedHashMap<>();
        if (Files.exists(comparison)) {
            readComparison(comparison, latency, rows, matches);
        }
        writeTpcH(docsDir, scenario, latency, rows, matches);
        writeTpcC(docsDir, scenario, entries);
        writeComparison(docsDir, scenario, latency, entries);
    }

    private static void readComparison(Path comparison,
                                       Map<String, Map<Integer, Double>> latency,
                                       Map<String, Map<Integer, Integer>> rows,
                                       Map<String, Boolean> matches) throws IOException {
        JsonArray array = JsonParser.parseString(Files.readString(comparison, StandardCharsets.UTF_8))
                .getAsJsonArray();
        for (JsonElement element : array) {
            JsonObject row = element.getAsJsonObject();
            String engine = row.get("engine").getAsString();
            int query = row.get("query").getAsInt();
            boolean matched = row.get("matches_reference").getAsBoolean();
            matches.put(engine + ".q" + query, matched);
            rows.computeIfAbsent(engine, k -> new LinkedHashMap<>()).put(query,
                    row.get("rows").getAsInt());
            if (matched) {
                latency.computeIfAbsent(engine, k -> new LinkedHashMap<>()).put(query,
                        row.get("latency_ms").getAsDouble());
            }
        }
    }

    private static void writeTpcH(Path docsDir, String scenario,
                                  Map<String, Map<Integer, Double>> latency,
                                  Map<String, Map<Integer, Integer>> rows,
                                  Map<String, Boolean> matches) throws IOException {
        StringBuilder md = new StringBuilder("# TPC-H results\n\n");
        md.append("Scenario: `").append(scenario).append("`. Latency is best-of-3 wall-clock ")
                .append("milliseconds from the weekly CI run; results are checked against the ")
                .append("engine-independent Java reference.\n\n");
        md.append("| Query |");
        for (String engine : ENGINES) {
            md.append(' ').append(engine).append(" (ms) |");
        }
        md.append('\n').append("|---:|");
        for (String engine : ENGINES) {
            md.append("---:|");
        }
        md.append('\n');
        for (int query = 1; query <= 22; query++) {
            md.append("| Q").append(query).append(" |");
            for (String engine : ENGINES) {
                Double value = latency.getOrDefault(engine, Map.of()).get(query);
                md.append(' ').append(value == null ? "n/a" : String.format(java.util.Locale.ROOT, "%.2f", value))
                        .append(" |");
            }
            md.append('\n');
        }
        md.append("\n## Latency distribution\n\n");
        for (String engine : ENGINES) {
            Map<Integer, Double> values = latency.get(engine);
            if (values == null || values.isEmpty()) {
                continue;
            }
            md.append("### ").append(engine).append("\n\n```mermaid\nxychart-beta\n")
                    .append("    title \"TPC-H latency (ms) - ").append(engine).append("\"\n")
                    .append("    x-axis [Q1, Q2, Q3, Q4, Q5, Q6, Q7, Q8, Q9, Q10, Q11, Q12, ")
                    .append("Q13, Q14, Q15, Q16, Q17, Q18, Q19, Q20, Q21, Q22]\n")
                    .append("    y-axis \"ms\" 0 --> ").append(axisMax(values)).append("\n")
                    .append("    bar [").append(series(values)).append("]\n```\n\n");
        }
        md.append("Queries that the external engine could not execute are reported as `n/a` ")
                .append("with the failure recorded in `analytics/tpch-comparison.json`.\n");
        write(docsDir.resolve("tpc-h-results.md"), md.toString());
    }

    private static void writeTpcC(Path docsDir, String scenario,
                                  List<BenchmarkMetrics.Entry> entries) throws IOException {
        StringBuilder md = new StringBuilder("# TPC-C results\n\n");
        md.append("Scenario: `").append(scenario).append("`. tpmC is New-Order transactions ")
                .append("per minute at the standard 45/43/4/4/4 mix; p99 is end-to-end ")
                .append("transaction latency. ClickHouse is excluded (no OLTP transactions).\n\n");
        md.append("| Engine | tpmC | p99 (ms) | Throughput (tps) | Failures |\n");
        md.append("|---|---:|---:|---:|---:|\n");
        for (String engine : ENGINES) {
            Double tpmC = latest(entries, "tpcc", scenario, "tpmC", engine);
            Double p99 = latest(entries, "tpcc", scenario, "p99_ms", engine);
            Double tps = latest(entries, "tpcc", scenario, "throughput_tps", engine);
            String failures = BenchmarkMetrics.SOURCE_CLICKHOUSE.equals(engine)
                    ? "n/a" : latestFailure(entries, scenario, engine);
            md.append("| ").append(engine).append(" | ").append(fmt(tpmC)).append(" | ")
                    .append(fmt(p99)).append(" | ").append(fmt(tps)).append(" | ")
                    .append(failures).append(" |\n");
        }
        Double diesel = latest(entries, "tpcc", scenario, "tpmC", BenchmarkMetrics.SOURCE_DIESEL);
        if (diesel != null) {
            appendTpmCChart(md, entries, scenario, diesel);
        }
        md.append("\nMethodology: same warehouse count and transaction mix for every engine; ")
                .append("the timing window excludes schema creation and data loading.\n");
        write(docsDir.resolve("tpc-c-results.md"), md.toString());
    }

    private static String latestFailure(List<BenchmarkMetrics.Entry> entries,
                                        String scenario, String engine) {
        for (int i = entries.size() - 1; i >= 0; i--) {
            BenchmarkMetrics.Entry e = entries.get(i);
            if ("tpcc".equals(e.workload()) && scenario.equals(e.scenario())
                    && "tpmC".equals(e.metric()) && engine.equals(e.source())) {
                return e.detail().isEmpty() ? "n/a" : e.detail();
            }
        }
        return "n/a";
    }

    private static void appendTpmCChart(StringBuilder md, List<BenchmarkMetrics.Entry> entries,
                                        String scenario, Double diesel) {
        List<String> labels = new ArrayList<>();
        List<Double> values = new ArrayList<>();
        Map<Integer, Double> chartValues = new LinkedHashMap<>();
        addChartValue(labels, values, chartValues, "DieselDB", diesel);
        addChartValue(labels, values, chartValues, "PostgreSQL16",
                latest(entries, "tpcc", scenario, "tpmC", BenchmarkMetrics.SOURCE_POSTGRES));
        addChartValue(labels, values, chartValues, "MySQL8",
                latest(entries, "tpcc", scenario, "tpmC", BenchmarkMetrics.SOURCE_MYSQL));
        md.append("\n```mermaid\nxychart-beta\n    title \"tpmC by engine\"\n")
                .append("    x-axis [").append(String.join(", ", labels)).append("]\n")
                .append("    y-axis \"tpmC\" 0 --> ").append(axisMax(chartValues)).append("\n")
                .append("    bar [");
        List<String> bars = new ArrayList<>();
        for (Double value : values) {
            bars.add(fmt(value));
        }
        md.append(String.join(", ", bars)).append("]\n```\n");
    }

    private static void writeComparison(Path docsDir, String scenario,
                                        Map<String, Map<Integer, Double>> latency,
                                        List<BenchmarkMetrics.Entry> entries) throws IOException {
        StringBuilder md = new StringBuilder("# Cross-engine comparison\n\n");
        md.append("DieselDB is compared with PostgreSQL 16, MySQL 8 and ClickHouse on the same ")
                .append("deterministic TPC-H dataset (`").append(scenario).append("`) and on ")
                .append("the TPC-C New-Order metric. External numbers come from real weekly CI ")
                .append("runs (no published third-party estimates); `n/a` means the engine could ")
                .append("not execute the query or does not support the workload, with the failure ")
                .append("reason recorded in `analytics/tpch-comparison.json`.\n\n");
        md.append("| Query | DieselDB (ms) | PostgreSQL 16 | MySQL 8 | ClickHouse | DieselDB / PG |\n");
        md.append("|---:|---:|---:|---:|---:|---:|\n");
        for (int q = 1; q <= 22; q++) {
            Double diesel = at(latency, BenchmarkMetrics.SOURCE_DIESEL, q);
            Double pg = at(latency, BenchmarkMetrics.SOURCE_POSTGRES, q);
            Double mysql = at(latency, BenchmarkMetrics.SOURCE_MYSQL, q);
            Double ch = at(latency, BenchmarkMetrics.SOURCE_CLICKHOUSE, q);
            md.append("| Q").append(q).append(" | ").append(fmt(diesel)).append(" | ")
                    .append(fmt(pg)).append(" | ").append(fmt(mysql)).append(" | ")
                    .append(fmt(ch)).append(" | ")
                    .append(diesel != null && pg != null && pg > 0
                            ? String.format(java.util.Locale.ROOT, "%.2fx", diesel / pg) : "n/a")
                    .append(" |\n");
        }
        md.append("\n## TPC-C tpmC\n\n| Engine | tpmC |\n|---|---:|\n");
        for (String engine : ENGINES) {
            md.append("| ").append(engine).append(" | ")
                    .append(fmt(latest(entries, "tpcc", scenario, "tpmC", engine))).append(" |\n");
        }
        md.append("\n## Caveats\n\n");
        md.append("- ClickHouse does not support OLTP transactions; only TPC-H is compared.\n");
        md.append("- Any external query that fails correctness verification is reported as `n/a` ")
                .append("with the error recorded in `analytics/tpch-comparison.json`.\n");
        md.append("- DieselDB correctness uses a miniature CI scale because canonical comma-join ")
                .append("queries build large cross products; the comparison scenario is recorded ")
                .append("in every report.\n");
        write(docsDir.resolve("comparison.md"), md.toString());
    }

    private static Double at(Map<String, Map<Integer, Double>> latency, String engine, int query) {
        return latency.getOrDefault(engine, Map.of()).get(query);
    }

    private static void addChartValue(List<String> labels, List<Double> values,
                                      Map<Integer, Double> chartValues, String label, Double value) {
        if (value != null) {
            labels.add(label);
            values.add(value);
            chartValues.put(chartValues.size() + 1, value);
        }
    }

    private static Double latest(List<BenchmarkMetrics.Entry> entries, String workload,
                                 String scenario, String metric, String source) {
        for (int i = entries.size() - 1; i >= 0; i--) {
            BenchmarkMetrics.Entry e = entries.get(i);
            if (workload.equals(e.workload()) && scenario.equals(e.scenario())
                    && metric.equals(e.metric()) && source.equals(e.source())) {
                return e.value();
            }
        }
        return null;
    }

    private static String series(Map<Integer, Double> values) {
        List<String> cells = new ArrayList<>();
        for (int q = 1; q <= 22; q++) {
            Double value = values.get(q);
            cells.add(value == null ? "0" : String.format(java.util.Locale.ROOT, "%.2f", value));
        }
        return String.join(", ", cells);
    }

    private static double axisMax(Map<Integer, Double> values) {
        double max = 1;
        for (double value : values.values()) {
            max = Math.max(max, value);
        }
        return max * 1.2;
    }

    private static String fmt(Double value) {
        if (value == null || !Double.isFinite(value)) {
            return "n/a";
        }
        return String.format(java.util.Locale.ROOT, "%.2f", value);
    }

    private static void write(Path path, String content) throws IOException {
        Files.writeString(path, content, StandardCharsets.UTF_8);
    }
}
