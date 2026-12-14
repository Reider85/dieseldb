package diesel.concurrency;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Deadlock prevention policy that aborts the requesting transaction on the first
 * conflicting lock instead of waiting for a cycle to be detected (no-wait).
 * This trades a higher abort rate under contention for low latency and no blocking
 * on low-contention workloads. Clients are expected to retry aborted transactions.
 */
public final class NoWaitPolicy implements DeadlockPreventionPolicy {

    static final double HIGH_CONTENTION_RATIO = 0.5;
    static final int MIN_WARNING_SAMPLE = 8;

    private static final Logger LOGGER = LoggerFactory.getLogger(NoWaitPolicy.class);

    private final AtomicLong conflicts = new AtomicLong();
    private final AtomicLong aborts = new AtomicLong();
    private final AtomicBoolean warned = new AtomicBoolean();

    @Override
    public Decision onConflict(long requesterTxid, long holderTxid) {
        conflicts.incrementAndGet();
        aborts.incrementAndGet();
        long observed = conflicts.get();
        double ratio = abortRatio();
        if (observed >= MIN_WARNING_SAMPLE && ratio > HIGH_CONTENTION_RATIO
                && warned.compareAndSet(false, true)) {
            LOGGER.warn("No-wait policy detected high contention: {} conflicts, abort ratio {} "
                            + "({} requester aborts); clients should retry with backoff",
                    observed, ratio, aborts.get());
        }
        return Decision.ABORT_REQUESTER;
    }

    /** Returns the number of conflicts seen by this policy. */
    public long conflicts() {
        return conflicts.get();
    }

    /** Returns the number of requester aborts requested by this policy. */
    public long aborts() {
        return aborts.get();
    }

    /** Returns aborts / conflicts, or 0 when no conflict has been seen. */
    public double abortRatio() {
        long observed = conflicts.get();
        return observed == 0 ? 0.0 : (double) aborts.get() / observed;
    }

    /** Returns true once the high-contention warning has been emitted. */
    public boolean hasWarned() {
        return warned.get();
    }

    /** Clears counters and re-arms the warning (for tests and policy reuse). */
    public void reset() {
        conflicts.set(0);
        aborts.set(0);
        warned.set(false);
    }
}
