package diesel;

import java.nio.file.Path;
import java.util.UUID;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import diesel.TxStatusTracker.TxStatus;
import diesel.concurrency.DeadlockPreventionPolicy;
import diesel.concurrency.NoWaitPolicy;
import diesel.concurrency.PreventionPolicyFactory;
import diesel.concurrency.TransactionAbortedException;
import diesel.concurrency.WaitDiePolicy;
import diesel.concurrency.WoundWaitPolicy;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * prompt4 #147: the configured prevention policy is consulted by the MVCC
 * SERIALIZABLE conflict detector, not only by the standalone LockManager.
 */
@Tag("concurrency")
class EnginePolicySwitchTest {

    @TempDir
    Path tempDir;

    private Database db;
    private int dbCounter;

    @AfterEach
    void tearDown() {
        if (db != null) {
            db.close();
            db = null;
        }
    }

    private void open(String name, DeadlockPreventionPolicy policy) {
        db = new Database(tempDir.resolve(name + dbCounter++).toString());
        db.setLockPreventionPolicy(policy);
        db.executeQuery("CREATE TABLE accounts (id LONG PRIMARY KEY, balance LONG)", null);
        db.executeQuery("INSERT INTO accounts (id, balance) VALUES (1, 1000)", null);
    }

    private UUID begin() {
        String result = (String) db.executeQuery("BEGIN TRANSACTION ISOLATION LEVEL SERIALIZABLE", null);
        return UUID.fromString(result.substring("Transaction started: ".length()));
    }

    private String update(UUID tx, long balance) {
        return "UPDATE accounts SET balance = " + balance + " WHERE id = 1";
    }

    @Test
    void detectionKeepsLegacySerializationFailure() {
        open("detection", null);
        UUID holder = begin();
        UUID requester = begin();
        db.executeQuery(update(holder, 900), holder);

        assertThrows(SerializationFailureException.class,
                () -> db.executeQuery(update(requester, 800), requester));
    }

    @Test
    void noWaitAbortsTheRequester() {
        open("nowait", new NoWaitPolicy());
        UUID holder = begin();
        UUID requester = begin();
        db.executeQuery(update(holder, 900), holder);

        TransactionAbortedException error = assertThrows(TransactionAbortedException.class,
                () -> db.executeQuery(update(requester, 800), requester));
        assertEquals("NoWaitPolicy", error.getPolicy());
        assertEquals(2L, error.getAbortedTxid());
    }

    @Test
    void waitDieAbortsTheYoungerRequester() {
        open("waitdie", new WaitDiePolicy());
        UUID holder = begin();
        UUID requester = begin();
        db.executeQuery(update(holder, 900), holder);

        TransactionAbortedException error = assertThrows(TransactionAbortedException.class,
                () -> db.executeQuery(update(requester, 800), requester));
        assertEquals("WaitDiePolicy", error.getPolicy());
        assertEquals(2L, error.getAbortedTxid());
    }

    @Test
    void woundWaitWoundsTheYoungerHolder() {
        open("woundwait", new WoundWaitPolicy());
        UUID requester = begin();
        UUID holder = begin();
        db.executeQuery(update(holder, 900), holder);

        assertDoesNotThrow(() -> db.executeQuery(update(requester, 800), requester));
        assertEquals(TxStatus.ABORTED, db.getTxStatusTracker().getStatus(2L),
                "the younger holder must be wounded so the older requester can proceed");
    }

    @Test
    void policySetterReachesTheConflictDetector() {
        open("switch", PreventionPolicyFactory.create(PreventionPolicyFactory.NO_WAIT));
        assertEquals(db.getLockPreventionPolicy(), db.getConflictDetector().getPreventionPolicy());

        db.setLockPreventionPolicy(null);
        assertEquals(null, db.getConflictDetector().getPreventionPolicy());
    }
}
