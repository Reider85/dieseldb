package diesel.benchmarks.tpch;

import diesel.Database;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/** Wall-clock measurement of the 22 canonical TPC-H queries through DieselDB. */
public final class TpcHLatencyRunner {

    public record Latency(int query, long micros, int rows, List<Long> samplesMicros) {

        public Latency {
            samplesMicros = List.copyOf(samplesMicros);
        }

        public double p99Micros() {
            if (samplesMicros.isEmpty()) {
                return micros;
            }
            List<Long> sorted = new ArrayList<>(samplesMicros);
            sorted.sort(Long::compareTo);
            int index = (int) Math.ceil(sorted.size() * 0.99) - 1;
            return sorted.get(Math.max(0, index));
        }

        public double queriesPerSecond() {
            return micros > 0 ? 1_000_000.0 / micros : 0;
        }
    }

    private TpcHLatencyRunner() {
    }

    public static Latency measure(diesel.Database db, int queryNumber, int warmups, int measuredRuns) {
        for (int i = 0; i < warmups; i++) {
            TpcHEngineExecutor.run(db, queryNumber);
        }
        long bestMicros = Long.MAX_VALUE;
        int rows = 0;
        List<Long> samples = new ArrayList<>();
        for (int i = 0; i < Math.max(1, measuredRuns); i++) {
            long start = System.nanoTime();
            Object result = TpcHEngineExecutor.run(db, queryNumber);
            long micros = (System.nanoTime() - start) / 1_000L;
            samples.add(micros);
            if (micros < bestMicros) {
                bestMicros = micros;
            }
            rows = rowCount(result);
        }
        return new Latency(queryNumber, bestMicros, rows, samples);
    }

    public static void writeReport(Path path, List<Latency> results) {
        StringBuilder sb = new StringBuilder();
        sb.append("# TPC-H latency\n\n");
        sb.append("| Query | Best time (us) | Rows |\n");
        sb.append("|---:|---:|---:|\n");
        for (Latency latency : results) {
            sb.append("| ").append(latency.query())
                    .append(" | ").append(latency.micros())
                    .append(" | ").append(latency.rows()).append(" |\n");
        }
        try {
            Path parent = path.toAbsolutePath().getParent();
            if (parent != null) {
                Files.createDirectories(parent);
            }
            Files.writeString(path, sb.toString(), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot write TPC-H latency report: " + path, e);
        }
    }

    private static int rowCount(Object result) {
        if (result instanceof List<?> rows) {
            return rows.size();
        }
        if (result instanceof Map<?, ?>) {
            return 1;
        }
        if (result instanceof Number number) {
            return number.intValue();
        }
        if (result != null && result.getClass().isArray()) {
            return java.lang.reflect.Array.getLength(result);
        }
        return 0;
    }
}
