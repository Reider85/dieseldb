package diesel.concurrency;

public interface DeadlockPreventionPolicy {

    enum Decision {
        WAIT,
        ABORT_REQUESTER,
        ABORT_HOLDER
    }

    Decision onConflict(long requesterTxid, long holderTxid);

    default String name() {
        return getClass().getSimpleName();
    }
}
