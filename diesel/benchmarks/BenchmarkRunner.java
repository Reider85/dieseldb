package diesel.benchmarks;

import diesel.Database;
import diesel.IsolationLevel;
import diesel.benchmarks.tpcc.TpcCAcidChecker;
import diesel.benchmarks.tpcc.TpcCConfig;
import diesel.benchmarks.tpcc.TpcCWorkload;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.stream.Stream;

/** Command-line entry point for the TPC-C certification benchmark. */
public final class BenchmarkRunner {

    private BenchmarkRunner() {
    }

    public static void main(String[] args) throws IOException {
        int transactions = args.length > 0 ? Integer.parseInt(args[0]) : 500;
        Path dataDir = Files.createTempDirectory("diesel-tpcc-");
        Database db = new Database(dataDir.toString());
        try {
            TpcCConfig config = TpcCConfig.ci();
            TpcCWorkload workload = new TpcCWorkload(db, config);
            workload.createSchema();
            workload.loadData();

            TpcCWorkload.TpcCResult result = workload.run(transactions, IsolationLevel.READ_COMMITTED);
            print("TPC-C: warehouses=%d transactions=%d new-orders=%d failures=%d%n",
                    result.warehouses(), result.transactions(), result.newOrders(), result.failures());
            print("TPC-C: elapsed=%.3fs tpmC=%.1f%n",
                    result.elapsedSeconds(), result.tpmC());

            TpcCAcidChecker.AcidReport acid = TpcCAcidChecker.checkAll(db, IsolationLevel.SERIALIZABLE);
            print("SERIALIZABLE ACID: dirty=%b non-repeatable=%b phantom=%b%n",
                    acid.dirtyReadPrevented(), acid.nonRepeatableReadPrevented(),
                    acid.phantomPrevented());
        } finally {
            db.close();
            deleteTree(dataDir);
        }
    }

    /**
     * Sole stdout channel of this benchmark CLI: result lines are the tool's
     * public contract, not application logging. Direct writes are confined to
     * this method, so java:S106 is suppressed here only.
     */
    @SuppressWarnings("java:S106")
    private static void print(String format, Object... args) {
        System.out.printf(format, args);
    }

    private static void deleteTree(Path dir) throws IOException {
        try (Stream<Path> paths = Files.walk(dir)) {
            paths.sorted(Comparator.reverseOrder()).forEach(path -> {
                try {
                    Files.deleteIfExists(path);
                } catch (IOException ignored) {
                    // best-effort cleanup of the temporary benchmark directory
                }
            });
        }
    }
}
