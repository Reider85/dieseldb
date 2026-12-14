package diesel;

import java.util.LinkedHashMap;
import java.util.Map;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

import diesel.ConfigLoader;
import diesel.concurrency.DeadlockPreventionPolicy;
import diesel.concurrency.LockManager;
import diesel.concurrency.LockMode;
import diesel.concurrency.NoWaitPolicy;
import diesel.concurrency.PreventionPolicyFactory;
import diesel.concurrency.WaitDiePolicy;
import diesel.concurrency.WoundWaitPolicy;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** prompt4 #147: the four policies are switchable via lock.prevention.policy. */
@Tag("concurrency")
@ResourceLock(ConfigLoader.LOCK_PREVENTION_POLICY)
class PolicySwitchTest {

    @TempDir
    Path tempDir;

    private final String previous = System.getProperty(ConfigLoader.LOCK_PREVENTION_POLICY);

    @AfterEach
    void restoreProperty() {
        if (previous == null) {
            System.clearProperty(ConfigLoader.LOCK_PREVENTION_POLICY);
        } else {
            System.setProperty(ConfigLoader.LOCK_PREVENTION_POLICY, previous);
        }
    }

    @Test
    void allFourPoliciesAreSelectableViaConfig() throws Exception {
        Map<String, Class<?>> expected = new LinkedHashMap<>();
        expected.put(PreventionPolicyFactory.DETECTION, null);
        expected.put(PreventionPolicyFactory.WAIT_DIE, WaitDiePolicy.class);
        expected.put(PreventionPolicyFactory.WOUND_WAIT, WoundWaitPolicy.class);
        expected.put(PreventionPolicyFactory.NO_WAIT, NoWaitPolicy.class);

        for (Map.Entry<String, Class<?>> entry : expected.entrySet()) {
            System.setProperty(ConfigLoader.LOCK_PREVENTION_POLICY, entry.getKey());
            assertEquals(entry.getKey(), ConfigLoader.getLockPreventionPolicy());

            DeadlockPreventionPolicy policy = PreventionPolicyFactory.fromConfig();
            if (entry.getValue() == null) {
                assertNull(policy, "detection must keep the null-policy legacy path");
            } else {
                assertInstanceOf(entry.getValue(), policy);
            }

            LockManager manager = LockManager.fromConfig();
            if (entry.getValue() == null) {
                assertNull(manager.getPreventionPolicy());
            } else {
                assertInstanceOf(entry.getValue(), manager.getPreventionPolicy());
            }
            verifyManagerWorks(manager, entry.getKey());
        }
    }

    @Test
    void configPolicyIsAppliedToNewDatabases() {
        System.setProperty(ConfigLoader.LOCK_PREVENTION_POLICY, PreventionPolicyFactory.NO_WAIT);
        Database db = new Database(tempDir.resolve("config-engine").toString());
        try {
            assertInstanceOf(NoWaitPolicy.class, db.getLockPreventionPolicy());
            assertEquals(db.getLockPreventionPolicy(), db.getConflictDetector().getPreventionPolicy());
        } finally {
            db.close();
        }
    }

    @Test
    void normalizedAndUnknownValuesAreHandled() {
        System.setProperty(ConfigLoader.LOCK_PREVENTION_POLICY, "WAIT-DIE");
        assertEquals(PreventionPolicyFactory.WAIT_DIE, ConfigLoader.getLockPreventionPolicy());
        assertInstanceOf(WaitDiePolicy.class, PreventionPolicyFactory.fromConfig());

        System.setProperty(ConfigLoader.LOCK_PREVENTION_POLICY, "bogus");
        assertEquals(PreventionPolicyFactory.DETECTION, ConfigLoader.getLockPreventionPolicy());
        assertNull(PreventionPolicyFactory.fromConfig());

        assertNull(PreventionPolicyFactory.create(null));
        assertNull(PreventionPolicyFactory.create("detection"));
    }

    private static void verifyManagerWorks(LockManager manager, String policyName) throws Exception {
        String resource = "row:" + policyName;
        manager.acquire(resource, LockMode.X, 11L);
        assertTrue(manager.heldModes(resource).contains(LockMode.X));
        manager.release(11L);
        assertTrue(manager.heldModes(resource).isEmpty());
    }
}
