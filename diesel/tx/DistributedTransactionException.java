package diesel.tx;

/**
 * A distributed transaction was aborted; no participant committed.
 */
public final class DistributedTransactionException extends RuntimeException {
    public DistributedTransactionException(String message) {
        super(message);
    }

    public DistributedTransactionException(String message, Throwable cause) {
        super(message, cause);
    }
}
