package diesel.benchmarks.reports;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("perf")
class ComparisonTest {

    private static final Path REPORT = Path.of("docs", "benchmarks", "comparison.md");

    @Test
    void reportContainsNumbersAndAllComparedEngines() throws IOException {
        assertTrue(Files.exists(REPORT), "public comparison report is missing");
        String markdown = Files.readString(REPORT);
        for (String engine : new String[]{"DieselDB", "PostgreSQL 16", "MySQL 8", "ClickHouse"}) {
            assertTrue(markdown.contains(engine), "missing comparison column for " + engine);
        }
        for (int query = 1; query <= 22; query++) {
            assertTrue(markdown.contains("| Q" + query + " |"), "missing TPC-H row Q" + query);
        }
        assertTrue(markdown.contains("## TPC-C tpmC"));
        assertTrue(markdown.contains("DieselDB / PG"));
        assertTrue(markdown.matches("(?s).*\\| Q1 \\| [0-9]+\\.[0-9]{2} \\|.*"),
                "DieselDB Q1 latency must be a measured number");
        assertTrue(Files.exists(Path.of("docs", "benchmarks", "tpc-c-results.md")));
        assertTrue(Files.exists(Path.of("docs", "benchmarks", "tpc-h-results.md")));
    }

    @Test
    void weeklyWorkflowAndRegressionScriptArePresent() throws IOException {
        String workflow = Files.readString(Path.of(".github", "workflows", "perf.yml"));
        assertTrue(workflow.contains("0 4 * * 1"), "weekly schedule is missing");
        assertTrue(workflow.contains("postgres:16") && workflow.contains("mysql:8.0")
                && workflow.contains("clickhouse/clickhouse-server"), "database services are missing");
        assertTrue(workflow.contains("regression-alert"), "alert job is missing");
        assertTrue(Files.exists(Path.of("scripts", "check-perf-regression.sh")));
        assertTrue(Files.readString(Path.of("scripts", "check-perf-regression.sh"))
                .contains("threshold"));
    }
}
