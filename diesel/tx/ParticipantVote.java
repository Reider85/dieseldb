package diesel.tx;

/**
 * Outcome of a participant's PREPARE vote in a two-phase commit.
 */
public final class ParticipantVote {
    public enum Decision { YES, NO }

    private final Decision decision;
    private final String reason;

    private ParticipantVote(Decision decision, String reason) {
        this.decision = decision;
        this.reason = reason;
    }

    public static ParticipantVote yes() {
        return new ParticipantVote(Decision.YES, "");
    }

    public static ParticipantVote no(String reason) {
        return new ParticipantVote(Decision.NO, reason == null ? "" : reason);
    }

    public Decision decision() {
        return decision;
    }

    public boolean isYes() {
        return decision == Decision.YES;
    }

    public String reason() {
        return reason;
    }
}
