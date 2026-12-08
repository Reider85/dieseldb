package diesel.tx;

/**
 * One participant's work in a distributed transaction.
 */
public record Work(TransactionParticipant participant, String sql) {
}
