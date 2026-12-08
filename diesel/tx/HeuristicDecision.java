package diesel.tx;

/**
 * Manual DBA resolution for an in-doubt transaction.
 */
public enum HeuristicDecision {
    NONE, COMMIT, ABORT
}
