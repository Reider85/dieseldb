package diesel.benchmarks.tpch;

import diesel.Database;
import diesel.benchmarks.tpch.TpcHLatencyRunner.Latency;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.stream.Stream;

/** Command-line entry point: generates a temporary TPC-H database and times all 22 queries. */
public final class TpcHBenchmark {

    private TpcHBenchmark() {
    }

    public static void main(String[] args) {
        TpcHConfig config = args.length > 0 && "full".equalsIgnoreCase(args[0])
                ? TpcHConfig.full() : TpcHConfig.ci();
        Path dataDir = null;
        Database db = null;
        try {
            dataDir = Files.createTempDirectory("diesel-tpch-");
            db = new Database(dataDir.toString());
            TpcHDataset dataset = TpcHDataGenerator.generate(config);
            TpcHDataGenerator.createSchema(db);
            TpcHDataGenerator.load(db, dataset);

            List<Latency> results = measureAllQueries(db);
            Path report = Paths.get("analytics", "tpch-latency.md");
            TpcHLatencyRunner.writeReport(report, results);
            out("Report: " + report.toAbsolutePath());
        } catch (Exception e) {
            e.printStackTrace();
        } finally {
            if (db != null) {
                db.close();
            }
            if (dataDir != null) {
                deleteTree(dataDir);
            }
        }
    }

    /**
     * Sole stdout channel of this benchmark CLI: per-query results and the
     * report path are the tool's public contract, not application logging.
     * Direct writes are confined to this method, so java:S106 is suppressed
     * here only.
     */
    @SuppressWarnings("java:S106")
    private static void out(Object message) {
        System.out.println(message);
    }

    private static List<Latency> measureAllQueries(Database db) {
        List<Latency> results = new ArrayList<>();
        for (int query = 1; query <= 22; query++) {
            try {
                Latency latency = TpcHLatencyRunner.measure(db, query, 1, 3);
                results.add(latency);
                out("TPC-H Q" + query + ": OK " + latency.micros()
                        + " us, " + latency.rows() + " rows");
            } catch (RuntimeException e) {
                out("TPC-H Q" + query + ": FAILED " + e.getMessage());
            }
        }
        return results;
    }

    private static void deleteTree(Path root) {
        try (Stream<Path> paths = Files.walk(root)) {
            paths.sorted(Comparator.reverseOrder()).forEach(TpcHBenchmark::deletePath);
        } catch (IOException ignored) {
            // best-effort cleanup of the temporary database directory
        }
    }

    private static void deletePath(Path path) {
        try {
            Files.deleteIfExists(path);
        } catch (IOException ignored) {
            // best-effort cleanup of the temporary database directory
        }
    }
}
