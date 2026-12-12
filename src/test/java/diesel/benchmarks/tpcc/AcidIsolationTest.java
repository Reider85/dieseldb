package diesel.benchmarks.tpcc;

import diesel.Database;
import diesel.IsolationLevel;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertTrue;

/** ACID isolation acceptance test for the TPC-C certification (prompt4 #139). */
@Tag("perf")
class AcidIsolationTest {

    @Test
    void serializablePreventsDirtyReadNonRepeatableReadAndPhantom(@TempDir Path tempDir) {
        Database db = new Database(tempDir.toString());
        try {
            TpcCAcidChecker.AcidReport report =
                    TpcCAcidChecker.checkAll(db, IsolationLevel.SERIALIZABLE);
            assertTrue(report.dirtyReadPrevented(), "dirty read must be prevented");
            assertTrue(report.nonRepeatableReadPrevented(), "non-repeatable read must be prevented");
            assertTrue(report.phantomPrevented(), "phantom must be prevented");
        } finally {
            db.close();
        }
    }

    @Test
    void readCommittedAlsoPreventsDirtyRead(@TempDir Path tempDir) {
        Database db = new Database(tempDir.toString());
        try {
            TpcCAcidChecker.AcidReport report =
                    TpcCAcidChecker.checkAll(db, IsolationLevel.READ_COMMITTED);
            assertTrue(report.dirtyReadPrevented(), "READ COMMITTED must prevent dirty reads");
        } finally {
            db.close();
        }
    }
}
