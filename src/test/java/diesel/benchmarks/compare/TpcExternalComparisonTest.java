package diesel.benchmarks.compare;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import diesel.benchmarks.metrics.BenchmarkMetrics;
import diesel.benchmarks.reports.BenchmarkReportGenerator;
import diesel.benchmarks.tpch.TpcHConfig;
import diesel.benchmarks.tpch.TpcHDataset;
import diesel.benchmarks.tpch.TpcHDataGenerator;
import diesel.benchmarks.tpch.TpcHQueries;
import diesel.benchmarks.tpch.TpcHReferenceCalculator;
import diesel.benchmarks.tpch.TpcHResultsVerifier;
import diesel.benchmarks.tpcc.TpcCConfig;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

import java.io.IOException;
import java.nio.file.Path;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Weekly real-engine comparison: TPC-H 22 queries + TPC-C tpmC. */
@Tag("perf")
@EnabledIfSystemProperty(named = "diesel.runExternalBenchmarks", matches = "true")
class TpcExternalComparisonTest {

    private static final Path HISTORY = Path.of("analytics", "perf_history.csv");
    private static final Path COMPARISON = Path.of("analytics", "tpch-comparison.json");
    private static final Path DOCS = Path.of("docs", "benchmarks");

    @Test
    @SuppressWarnings("unchecked")
    void comparesAllEnginesAndWritesReports() throws IOException, SQLException {
        double scaleFactor = Double.parseDouble(System.getenv().getOrDefault("DIESEL_TPCH_SF", "0.01"));
        TpcHConfig config = new TpcHConfig(scaleFactor, 42L);
        String scenario = scaleFactor == TpcHConfig.ci().scaleFactor()
                ? "ci-miniature" : "sf-" + scaleFactor;
        String commit = System.getenv().getOrDefault("GITHUB_SHA", "local");
        TpcHDataset dataset = TpcHDataGenerator.generate(config);
        Map<Integer, List<String>> reference = TpcHReferenceCalculator.compute(dataset);

        List<Map<String, Object>> comparison = new ArrayList<>();
        compareDiesel(dataset, reference, scenario, commit, comparison);
        for (String name : List.of(BenchmarkMetrics.SOURCE_POSTGRES, BenchmarkMetrics.SOURCE_MYSQL,
                BenchmarkMetrics.SOURCE_CLICKHOUSE)) {
            try (ExternalDatabase engine = open(name)) {
                engine.load(dataset);
                try {
                    compareTpch(engine, scenario, commit, reference, comparison);
                } catch (RuntimeException | SQLException e) {
                    recordEngineFailure(name, e, scenario, commit, comparison);
                }
                if (!"clickhouse".equals(engine.engine())) {
                    try {
                        compareTpcC(engine, scenario, commit);
                    } catch (RuntimeException | SQLException | AssertionError e) {
                        recordTpcCFailure(name, e, scenario, commit);
                    }
                }
            } catch (RuntimeException | SQLException e) {
                recordEngineFailure(name, e, scenario, commit, comparison);
            }
        }

        Gson gson = new GsonBuilder().setPrettyPrinting().create();
        java.nio.file.Files.createDirectories(COMPARISON.toAbsolutePath().getParent());
        java.nio.file.Files.writeString(COMPARISON, gson.toJson(comparison));
        BenchmarkReportGenerator.generate(HISTORY, COMPARISON, DOCS, scenario);
        assertFalse(comparison.isEmpty(), "no external measurements recorded");
    }

    private static ExternalDatabase open(String engine) throws SQLException {
        return switch (engine) {
            case BenchmarkMetrics.SOURCE_POSTGRES -> new PostgresDatabase();
            case BenchmarkMetrics.SOURCE_MYSQL -> new MysqlDatabase();
            case BenchmarkMetrics.SOURCE_CLICKHOUSE -> new ClickHouseDatabase();
            default -> throw new IllegalArgumentException("Unknown engine: " + engine);
        };
    }

    private void recordEngineFailure(String engine, Exception failure, String scenario, String commit,
                                     List<Map<String, Object>> comparison) throws IOException {
        String error = failure.getMessage() == null
                ? failure.getClass().getSimpleName() : failure.getMessage();
        for (int query = 1; query <= 22; query++) {
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("engine", engine);
            row.put("query", query);
            row.put("latency_ms", 0.0);
            row.put("rows", 0);
            row.put("matches_reference", false);
            row.put("error", error);
            comparison.add(row);
        }
        if (!"clickhouse".equals(engine)) {
            recordTpcCFailure(engine, failure, scenario, commit);
        }
    }

    private void recordTpcCFailure(String engine, Throwable failure, String scenario, String commit)
            throws IOException {
        String error = failure.getMessage() == null
                ? failure.getClass().getSimpleName() : failure.getMessage();
        BenchmarkMetrics.append(HISTORY, new BenchmarkMetrics.Entry(BenchmarkMetrics.now(),
                "tpcc", scenario, "tpmC", Double.NaN, "tpmC", engine, commit,
                "error=" + error.replace('\n', ' ')));
        BenchmarkMetrics.append(HISTORY, new BenchmarkMetrics.Entry(BenchmarkMetrics.now(),
                "tpcc", scenario, "p99_ms", Double.NaN, "ms", engine, commit, ""));
        BenchmarkMetrics.append(HISTORY, new BenchmarkMetrics.Entry(BenchmarkMetrics.now(),
                "tpcc", scenario, "throughput_tps", Double.NaN, "tps", engine, commit, ""));
    }

    @SuppressWarnings("unchecked")
    private void compareDiesel(TpcHDataset dataset, Map<Integer, List<String>> reference,
                               String scenario, String commit, List<Map<String, Object>> comparison)
            throws IOException {
        diesel.BenchmarkSupport.setMaxResultRows(0);
        Path dataDir = java.nio.file.Files.createTempDirectory("diesel-cert-");
        diesel.Database db = new diesel.Database(dataDir.toString());
        try {
            diesel.benchmarks.tpch.TpcHDataGenerator.createSchema(db);
            diesel.benchmarks.tpch.TpcHDataGenerator.load(db, dataset);
            for (int query = 1; query <= 22; query++) {
                diesel.benchmarks.tpch.TpcHLatencyRunner.Latency latency =
                        diesel.benchmarks.tpch.TpcHLatencyRunner.measure(db, query, 1, 3);
                List<Map<String, Object>> rows = (List<Map<String, Object>>)
                        diesel.benchmarks.tpch.TpcHEngineExecutor.run(db, query);
                TpcHResultsVerifier.verify(query, rows, reference);
                double millis = latency.micros() / 1_000.0;
                BenchmarkMetrics.append(HISTORY, new BenchmarkMetrics.Entry(BenchmarkMetrics.now(),
                        "tpch", scenario, "latency.q" + query + ".ms", millis, "ms",
                        BenchmarkMetrics.SOURCE_DIESEL, commit, "rows=" + rows.size()));
                BenchmarkMetrics.append(HISTORY, new BenchmarkMetrics.Entry(BenchmarkMetrics.now(),
                        "tpch", scenario, "throughput.q" + query + ".qps", latency.queriesPerSecond(),
                        "qps", BenchmarkMetrics.SOURCE_DIESEL, commit, ""));
                Map<String, Object> row = new LinkedHashMap<>();
                row.put("engine", BenchmarkMetrics.SOURCE_DIESEL);
                row.put("query", query);
                row.put("latency_ms", millis);
                row.put("rows", rows.size());
                row.put("matches_reference", true);
                row.put("error", "");
                comparison.add(row);
            }
            diesel.benchmarks.tpcc.TpcCWorkload workload = new diesel.benchmarks.tpcc.TpcCWorkload(
                    db, TpcCConfig.ci());
            workload.createSchema();
            workload.loadData();
            diesel.benchmarks.tpcc.TpcCWorkload.TpcCResult result = workload.run(200);
            BenchmarkMetrics.append(HISTORY, new BenchmarkMetrics.Entry(BenchmarkMetrics.now(),
                    "tpcc", scenario, "tpmC", result.tpmC(), "tpmC",
                    BenchmarkMetrics.SOURCE_DIESEL, commit, "newOrders=" + result.newOrders()));
            BenchmarkMetrics.append(HISTORY, new BenchmarkMetrics.Entry(BenchmarkMetrics.now(),
                    "tpcc", scenario, "p99_ms", result.p99Micros() / 1_000.0, "ms",
                    BenchmarkMetrics.SOURCE_DIESEL, commit, ""));
            BenchmarkMetrics.append(HISTORY, new BenchmarkMetrics.Entry(BenchmarkMetrics.now(),
                    "tpcc", scenario, "throughput_tps", result.throughputPerSecond(), "tps",
                    BenchmarkMetrics.SOURCE_DIESEL, commit, ""));
        } finally {
            db.close();
            diesel.BenchmarkSupport.cleanup(dataDir);
        }
    }

    private void compareTpch(ExternalDatabase engine, String scenario, String commit,
                             Map<Integer, List<String>> reference,
                             List<Map<String, Object>> comparison) throws SQLException, IOException {
        for (int query = 1; query <= 22; query++) {
            String sql = ExternalQueryVariants.sql(engine.engine(), query);
            double bestMicros = Double.POSITIVE_INFINITY;
            int rows = 0;
            boolean matches = true;
            String error = "";
            for (int run = 0; run < 4; run++) {
                try {
                    List<Map<String, Object>> actual = engine.query(sql);
                    if (run == 0) {
                        TpcHResultsVerifier.verify(query, actual, reference);
                        rows = actual.size();
                    }
                    long start = System.nanoTime();
                    engine.query(sql);
                    bestMicros = Math.min(bestMicros, (System.nanoTime() - start) / 1_000.0);
                } catch (RuntimeException | SQLException | AssertionError e) {
                    matches = false;
                    error = e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage();
                    break;
                }
            }
            double millis = matches && Double.isFinite(bestMicros) ? bestMicros / 1_000.0 : 0.0;
            if (matches) {
                BenchmarkMetrics.append(HISTORY, new BenchmarkMetrics.Entry(
                        BenchmarkMetrics.now(), "tpch", scenario, "latency.q" + query + ".ms", millis,
                        "ms", engine.engine(), commit, "rows=" + rows));
                BenchmarkMetrics.append(HISTORY, new BenchmarkMetrics.Entry(
                        BenchmarkMetrics.now(), "tpch", scenario, "throughput.q" + query + ".qps",
                        millis > 0 ? 1_000.0 / millis : 0, "qps", engine.engine(), commit, ""));
            }
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("engine", engine.engine());
            row.put("query", query);
            row.put("latency_ms", millis);
            row.put("rows", rows);
            row.put("matches_reference", matches);
            row.put("error", error);
            comparison.add(row);
        }
    }

    private void compareTpcC(ExternalDatabase engine, String scenario, String commit)
            throws SQLException, IOException {
        java.sql.Connection connection = ((JdbcDatabase) engine).connection();
        ExternalTpcCWorkload workload = new ExternalTpcCWorkload(connection, TpcCConfig.ci());
        workload.load();
        ExternalTpcCWorkload.Result result = workload.run(200);
        assertTrue(result.failures() <= 10, "TPC-C failures on " + engine.engine() + ": " + result.failures());
        BenchmarkMetrics.append(HISTORY, new BenchmarkMetrics.Entry(BenchmarkMetrics.now(),
                "tpcc", scenario, "tpmC", result.tpmC(), "tpmC", engine.engine(), commit,
                "newOrders=" + result.newOrders()));
        BenchmarkMetrics.append(HISTORY, new BenchmarkMetrics.Entry(BenchmarkMetrics.now(),
                "tpcc", scenario, "p99_ms", result.p99Micros() / 1_000.0, "ms", engine.engine(), commit, ""));
        BenchmarkMetrics.append(HISTORY, new BenchmarkMetrics.Entry(BenchmarkMetrics.now(),
                "tpcc", scenario, "throughput_tps", result.transactions() / result.elapsedSeconds(),
                "tps", engine.engine(), commit, ""));
    }
}
