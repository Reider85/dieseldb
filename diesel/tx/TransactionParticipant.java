package diesel.tx;

/**
 * A remote shard that can execute participant SQL on its own connection.
 */
public interface TransactionParticipant {
    String id();

    Object execute(String sql);

    /**
     * Votes on a participant operation: YES when the SQL succeeded, NO with the
     * failure reason otherwise (prompt4 #116). A NO vote aborts the whole
     * distributed transaction.
     */
    default ParticipantVote vote(String sql) {
        try {
            execute(sql);
            return ParticipantVote.yes();
        } catch (RuntimeException e) {
            return ParticipantVote.no(e.getMessage());
        }
    }
}
