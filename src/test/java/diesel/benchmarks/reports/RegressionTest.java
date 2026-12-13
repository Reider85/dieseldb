package diesel.benchmarks.reports;

import diesel.benchmarks.metrics.BenchmarkMetrics;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("perf")
class RegressionTest {

    @TempDir
    Path tempDir;

    @Test
    void historyIsAppendOnlyAndRoundTripsQuotedCells() throws IOException {
        Path csv = tempDir.resolve("perf_history.csv");
        BenchmarkMetrics.append(csv, metric("2026-01-01T00:00:00Z", "tpcc", "sf-1", "tpmC", 1000,
                "tpmC", "diesel", "abc123", "newOrders=45"));
        BenchmarkMetrics.append(csv, metric("2026-01-02T00:00:00Z", "tpch", "sf-1", "latency.q1.ms", 250,
                "ms", "postgresql16", "abc123", "rows=6"));
        List<BenchmarkMetrics.Entry> entries = BenchmarkMetrics.read(csv);
        assertEquals(2, entries.size());
        assertEquals("newOrders=45", entries.get(0).detail());
        assertEquals(250, entries.get(1).value());
        assertEquals(1000, BenchmarkMetrics.baseline(entries, "tpcc", "sf-1", "tpmC", "diesel"));
    }

    @Test
    void detectsWorseThanTenPercentByMetricDirection() {
        assertTrue(BenchmarkMetrics.isRegression("latency.q1.ms", 100, 111, 0.10));
        assertFalse(BenchmarkMetrics.isRegression("latency.q1.ms", 100, 110, 0.10));
        assertTrue(BenchmarkMetrics.isRegression("tpmC", 1000, 899, 0.10));
        assertFalse(BenchmarkMetrics.isRegression("tpmC", 1000, 901, 0.10));
        assertFalse(BenchmarkMetrics.isRegression("latency.q1.ms", 0, 100, 0.10));
    }

    private BenchmarkMetrics.Entry metric(String timestamp, String workload, String scenario,
                                          String name, double value, String unit, String source,
                                          String commit, String detail) {
        return new BenchmarkMetrics.Entry(timestamp, workload, scenario, name, value, unit,
                source, commit, detail);
    }
}
