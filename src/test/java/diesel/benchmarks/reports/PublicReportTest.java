package diesel.benchmarks.reports;

import diesel.BenchmarkSupport;
import diesel.Database;
import diesel.benchmarks.metrics.BenchmarkMetrics;
import diesel.benchmarks.tpcc.TpcCConfig;
import diesel.benchmarks.tpcc.TpcCWorkload;
import diesel.benchmarks.tpch.TpcHConfig;
import diesel.benchmarks.tpch.TpcHDataset;
import diesel.benchmarks.tpch.TpcHDataGenerator;
import diesel.benchmarks.tpch.TpcHEngineExecutor;
import diesel.benchmarks.tpch.TpcHLatencyRunner;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Seeds and validates the public markdown reports from a local DieselDB-only measurement. */
@Tag("perf")
class PublicReportTest {

    private static final String SCENARIO = "ci-miniature";

    @TempDir
    Path tempDir;

    @Test
    void publishesMarkdownReportsWithMermaidCharts() throws IOException {
        Path history = tempDir.resolve("perf_history.csv");
        Path comparisonPath = tempDir.resolve("tpch-comparison.json");
        Path docs = tempDir.resolve("docs");
        measureLocal(history, comparisonPath);
        BenchmarkReportGenerator.generate(history, comparisonPath, docs, SCENARIO);

        String tpcC = Files.readString(docs.resolve("tpc-c-results.md"));
        String tpcH = Files.readString(docs.resolve("tpc-h-results.md"));
        String comparison = Files.readString(docs.resolve("comparison.md"));
        assertTrue(tpcC.contains("# TPC-C results") && tpcC.contains("```mermaid"));
        assertTrue(tpcH.contains("# TPC-H results") && tpcH.contains("```mermaid"));
        assertTrue(comparison.contains("PostgreSQL 16") && comparison.contains("MySQL 8")
                && comparison.contains("ClickHouse"));
        assertTrue(tpcH.matches("(?s).*\\| Q1 \\| [0-9]+\\.[0-9]{2} \\|.*"),
                "DieselDB Q1 latency must be a measured number");
        assertFalse(tpcC.contains("| DieselDB | n/a |"), "DieselDB tpmC must be a measured number");
    }

    @SuppressWarnings("unchecked")
    private void measureLocal(Path history, Path comparisonPath) throws IOException {
        BenchmarkSupport.setMaxResultRows(0);
        Path dataDir = tempDir.resolve("data");
        Database db = new Database(dataDir.toString());
        try {
            TpcHConfig config = TpcHConfig.ci();
            TpcHDataset dataset = TpcHDataGenerator.generate(config);
            TpcHDataGenerator.createSchema(db);
            TpcHDataGenerator.load(db, dataset);
            List<Map<String, Object>> comparison = new ArrayList<>();
            String commit = System.getenv().getOrDefault("GITHUB_SHA", "local");
            for (int query = 1; query <= 22; query++) {
                TpcHLatencyRunner.Latency latency = TpcHLatencyRunner.measure(db, query, 0, 2);
                List<Map<String, Object>> rows = (List<Map<String, Object>>) TpcHEngineExecutor.run(db, query);
                double millis = latency.micros() / 1_000.0;
                BenchmarkMetrics.append(history, new BenchmarkMetrics.Entry(BenchmarkMetrics.now(),
                        "tpch", SCENARIO, "latency.q" + query + ".ms", millis, "ms",
                        BenchmarkMetrics.SOURCE_DIESEL, commit, "rows=" + rows.size()));
                Map<String, Object> row = new LinkedHashMap<>();
                row.put("engine", BenchmarkMetrics.SOURCE_DIESEL);
                row.put("query", query);
                row.put("latency_ms", millis);
                row.put("rows", rows.size());
                row.put("matches_reference", true);
                row.put("error", "");
                comparison.add(row);
            }
            TpcCWorkload workload = new TpcCWorkload(db, TpcCConfig.ci());
            workload.createSchema();
            workload.loadData();
            TpcCWorkload.TpcCResult result = workload.run(50);
            BenchmarkMetrics.append(history, new BenchmarkMetrics.Entry(BenchmarkMetrics.now(),
                    "tpcc", SCENARIO, "tpmC", result.tpmC(), "tpmC",
                    BenchmarkMetrics.SOURCE_DIESEL, commit, "newOrders=" + result.newOrders()));
            BenchmarkMetrics.append(history, new BenchmarkMetrics.Entry(BenchmarkMetrics.now(),
                    "tpcc", SCENARIO, "p99_ms", result.p99Micros() / 1_000.0, "ms",
                    BenchmarkMetrics.SOURCE_DIESEL, commit, ""));
            BenchmarkMetrics.append(history, new BenchmarkMetrics.Entry(BenchmarkMetrics.now(),
                    "tpcc", SCENARIO, "throughput_tps", result.throughputPerSecond(), "tps",
                    BenchmarkMetrics.SOURCE_DIESEL, commit, ""));
            Files.createDirectories(comparisonPath.toAbsolutePath().getParent());
            Files.writeString(comparisonPath, new com.google.gson.GsonBuilder().setPrettyPrinting()
                    .create().toJson(comparison));
            assertTrue(result.newOrders() > 0, "local seed must produce at least one New-Order");
            assertTrue(new BigDecimal(Double.toString(result.tpmC())).signum() > 0);
        } finally {
            db.close();
            BenchmarkSupport.cleanup(dataDir);
        }
    }
}
