package diesel.concurrency;

public final class WoundWaitPolicy implements DeadlockPreventionPolicy {

    @Override
    public Decision onConflict(long requesterTxid, long holderTxid) {
        return requesterTxid < holderTxid ? Decision.ABORT_HOLDER : Decision.WAIT;
    }
}
