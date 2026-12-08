package diesel.tx;

/**
 * Raised when a participant is unreachable in the commit phase, so the
 * coordinator cannot decide atomically without a DBA override.
 */
public final class HeuristicException extends RuntimeException {
    private final String gid;
    private final HeuristicDecision decision;

    public HeuristicException(String gid, String message, HeuristicDecision decision) {
        super(message);
        this.gid = gid;
        this.decision = decision;
    }

    public String gid() {
        return gid;
    }

    public HeuristicDecision decision() {
        return decision;
    }
}
