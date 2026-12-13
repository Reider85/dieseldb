package diesel.concurrency;

import java.util.Objects;

public final class TransactionAbortedException extends RuntimeException {

    private final long abortedTxid;
    private final String policy;

    public TransactionAbortedException(long abortedTxid, String policy) {
        super(buildMessage(abortedTxid, policy));
        this.abortedTxid = abortedTxid;
        this.policy = Objects.requireNonNull(policy, "Policy cannot be null");
    }

    public long getAbortedTxid() {
        return abortedTxid;
    }

    public String getPolicy() {
        return policy;
    }

    private static String buildMessage(long abortedTxid, String policy) {
        return "Transaction " + abortedTxid + " aborted by deadlock prevention policy "
                + policy + ". Retry recommended.";
    }
}
