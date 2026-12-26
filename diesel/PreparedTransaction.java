package diesel;

import java.util.UUID;

/**
 * A locally prepared participant transaction, detached from its client
 * connection until COMMIT PREPARED / ROLLBACK PREPARED resolves it.
 */
 record PreparedTransaction(String gid, UUID transactionId, Transaction transaction) {
    

    

    
}
