package diesel.tx;

/**
 * Durable coordinator states for a distributed transaction.
 */
public enum CoordinatorState {
    PREPARING, PREPARED, COMMITTING, COMMITTED, ABORTING, ABORTED, HEURISTIC
}
