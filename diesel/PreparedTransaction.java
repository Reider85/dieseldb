package diesel;

import java.util.UUID;

/**
 * A locally prepared participant transaction, detached from its client
 * connection until COMMIT PREPARED / ROLLBACK PREPARED resolves it.
 */
final class PreparedTransaction {
    private final String gid;
    private final UUID transactionId;
    private final Transaction transaction;

    PreparedTransaction(String gid, UUID transactionId, Transaction transaction) {
        this.gid = gid;
        this.transactionId = transactionId;
        this.transaction = transaction;
    }

    String gid() {
        return gid;
    }

    UUID transactionId() {
        return transactionId;
    }

    Transaction transaction() {
        return transaction;
    }
}
