package diesel.concurrency;

public final class WaitDiePolicy implements DeadlockPreventionPolicy {

    @Override
    public Decision onConflict(long requesterTxid, long holderTxid) {
        return requesterTxid < holderTxid ? Decision.WAIT : Decision.ABORT_REQUESTER;
    }
}
