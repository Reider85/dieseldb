package diesel.benchmarks.tpcc;

import diesel.Database;
import diesel.IsolationLevel;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Acceptance test for prompt4 #139: 10 warehouses, ACID checks and > 100 tpmC. */
@Tag("perf")
class TpcCTest {

    private Database db;

    @AfterEach
    void tearDown() {
        if (db != null) {
            db.close();
            db = null;
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void tenWarehousesAcidPropertiesAndThroughput(@TempDir Path tempDir) {
        db = new Database(tempDir.toString());
        TpcCConfig config = TpcCConfig.ci();
        assertEquals(10, config.warehouses());

        TpcCWorkload workload = new TpcCWorkload(db, config);
        workload.createSchema();
        workload.loadData();

        TpcCWorkload.TpcCResult result = workload.run(200, IsolationLevel.READ_COMMITTED);
        assertEquals(0, result.failures(), "no TPC-C transaction may fail");
        assertEquals(200, result.transactions());
        assertTrue(result.newOrders() > 0, "the mix must include New-Order transactions");
        assertTrue(result.tpmC() > 100, "tpmC must exceed 100, was " + result.tpmC());

        Map<String, Object> orders = (Map<String, Object>) ((java.util.List<?>) db.executeQuery(
                "SELECT COUNT(*) FROM TPCC_ORDERS", null)).get(0);
        assertTrue(((Number) orders.values().iterator().next()).longValue() > 0,
                "New-Order transactions must leave orders behind");

        TpcCAcidChecker.AcidReport acid =
                TpcCAcidChecker.checkAll(db, IsolationLevel.SERIALIZABLE);
        assertTrue(acid.allPassed(), "SERIALIZABLE must prevent all covered anomalies: " + acid);
    }
}
