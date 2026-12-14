package diesel.concurrency;

import java.util.Locale;
import java.util.function.LongPredicate;

import diesel.ConfigLoader;

/**
 * Maps the {@code lock.prevention.policy} configuration value to the policy
 * instance used by {@link LockManager} and by the MVCC conflict detector.
 *
 * <p>{@code detection} (the default) returns {@code null}: the caller keeps the
 * legacy detection-based behaviour byte-for-byte. An unknown value is treated
 * as {@code detection} so a typo can never silently disable deadlock handling.
 */
public final class PreventionPolicyFactory {

    public static final String WAIT_DIE = "wait_die";
    public static final String WOUND_WAIT = "wound_wait";
    public static final String NO_WAIT = "no_wait";
    public static final String DETECTION = "detection";

    private PreventionPolicyFactory() {
    }

    /** Returns the policy for the given name, or null for {@code detection}. */
    public static DeadlockPreventionPolicy create(String name) {
        if (name == null) {
            return null;
        }
        String normalized = name.trim().toLowerCase(Locale.ROOT)
                .replace('-', '_').replace(' ', '_');
        return switch (normalized) {
            case WAIT_DIE -> new WaitDiePolicy();
            case WOUND_WAIT -> new WoundWaitPolicy();
            case NO_WAIT -> new NoWaitPolicy();
            default -> null;
        };
    }

    /** Resolves the policy from {@code lock.prevention.policy}. */
    public static DeadlockPreventionPolicy fromConfig() {
        return create(ConfigLoader.getLockPreventionPolicy());
    }

    /** Creates a {@link LockManager} configured from lock.prevention.policy and lock.timeout.ms. */
    public static LockManager newLockManager() {
        long timeout = Long.getLong(LockTimeoutManager.TIMEOUT_KEY,
                ConfigLoader.getLong(LockTimeoutManager.TIMEOUT_KEY, LockTimeoutManager.DEFAULT_TIMEOUT_MS));
        DeadlockPreventionPolicy policy = fromConfig();
        return policy == null ? new LockManager(timeout) : new LockManager(timeout, policy);
    }

    /**
     * Consults a policy for a requester/holder conflict. ABORT_REQUESTER throws
     * immediately; ABORT_HOLDER wounds the holder (falling back to aborting the
     * requester when the holder cannot be found); WAIT and a null policy are
     * no-ops so the caller keeps its detection-based path.
     */
    public static boolean applyPolicy(DeadlockPreventionPolicy policy, long requesterTxid,
                                      long holderTxid, LongPredicate woundHolder) {
        if (policy == null || holderTxid <= 0 || holderTxid == requesterTxid) {
            return false;
        }
        DeadlockPreventionPolicy.Decision decision = policy.onConflict(requesterTxid, holderTxid);
        if (decision == DeadlockPreventionPolicy.Decision.ABORT_REQUESTER) {
            throw new TransactionAbortedException(requesterTxid, policy.name());
        }
        if (decision == DeadlockPreventionPolicy.Decision.ABORT_HOLDER) {
            if (!woundHolder.test(holderTxid)) {
                throw new TransactionAbortedException(requesterTxid, policy.name());
            }
            return true;
        }
        return false;
    }
}
