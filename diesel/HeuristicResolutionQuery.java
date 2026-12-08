package diesel;

import diesel.tx.HeuristicDecision;

/**
 * Parsed {@code HEURISTIC COMMIT|ABORT '<gid>'} statement (prompt4 #117).
 * A DBA uses it to resolve an in-doubt transaction after a participant has been
 * unavailable long enough that automatic recovery cannot finish it.
 */
final class HeuristicResolutionQuery implements TransactionQuery {
    private final String gid;
    private final HeuristicDecision decision;

    HeuristicResolutionQuery(String gid, HeuristicDecision decision) {
        this.gid = gid;
        this.decision = decision;
    }

    String gid() {
        return gid;
    }

    HeuristicDecision decision() {
        return decision;
    }

    @Override
    public String execute(Table table) {
        throw new UnsupportedOperationException("HEURISTIC resolution is handled by Database directly");
    }
}
