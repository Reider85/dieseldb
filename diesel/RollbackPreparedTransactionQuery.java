package diesel;

/**
 * Parsed ROLLBACK PREPARED 'gid' statement (prompt4 #116).
 */
final class RollbackPreparedTransactionQuery implements TransactionQuery {
    private final String gid;

    RollbackPreparedTransactionQuery(String gid) {
        this.gid = gid;
    }

    String gid() {
        return gid;
    }

    @Override
    public String execute(Table table) {
        throw new UnsupportedOperationException("ROLLBACK PREPARED is handled by Database directly");
    }
}
