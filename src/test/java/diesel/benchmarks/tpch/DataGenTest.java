package diesel.benchmarks.tpch;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("perf")
class DataGenTest {

    @Test
    void generatesScaleFactorOneInUnderFiveMinutesWithoutMaterializingRows() {
        TpcHConfig config = TpcHConfig.full();
        Map<String, Long> counts = new HashMap<>();
        long start = System.nanoTime();
        TpcHDataGenerator.stream(config, (table, row) -> counts.merge(table, 1L, Long::sum));
        long elapsedMinutes = (System.nanoTime() - start) / 60_000_000_000L;

        for (String table : TpcHDataset.tableNames()) {
            assertEquals(config.expectedRows(table), counts.getOrDefault(table, 0L), table);
        }
        assertTrue(elapsedMinutes < 5, "SF=1 generation took " + elapsedMinutes + " min");
    }

    @Test
    void generationIsDeterministicForTheSameSeed() {
        TpcHConfig config = TpcHConfig.ci();
        assertEquals(sampleRows(config), sampleRows(config));
    }

    private List<Map<String, Object>> sampleRows(TpcHConfig config) {
        List<Map<String, Object>> rows = new ArrayList<>();
        TpcHDataGenerator.stream(config, (table, row) -> {
            if ("LINEITEM".equals(table) && rows.size() < 20) {
                rows.add(row);
            }
        });
        return rows;
    }
}
