package diesel;

/**
 * Parsed COMMIT PREPARED 'gid' statement (prompt4 #116).
 */
final class CommitPreparedTransactionQuery implements TransactionQuery {
    private final String gid;

    CommitPreparedTransactionQuery(String gid) {
        this.gid = gid;
    }

    String gid() {
        return gid;
    }

    @Override
    public String execute(Table table) {
        throw new UnsupportedOperationException("COMMIT PREPARED is handled by Database directly");
    }
}
