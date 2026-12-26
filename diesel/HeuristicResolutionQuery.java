package diesel;

import diesel.tx.HeuristicDecision;

/**
 * Parsed {@code HEURISTIC COMMIT|ABORT '<gid>'} statement (prompt4 #117).
 * A DBA uses it to resolve an in-doubt transaction after a participant has been
 * unavailable long enough that automatic recovery cannot finish it.
 */
 record HeuristicResolutionQuery(String gid, HeuristicDecision decision) implements TransactionQuery {
    

    

    @Override
    public String execute(Table table) {
        throw new UnsupportedOperationException("HEURISTIC resolution is handled by Database directly");
    }
}
