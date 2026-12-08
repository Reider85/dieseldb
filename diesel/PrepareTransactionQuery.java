package diesel;

/**
 * Parsed PREPARE TRANSACTION 'gid' statement (prompt4 #116).
 */
final class PrepareTransactionQuery implements TransactionQuery {
    private final String gid;

    PrepareTransactionQuery(String gid) {
        this.gid = gid;
    }

    String gid() {
        return gid;
    }

    @Override
    public String execute(Table table) {
        throw new UnsupportedOperationException("PREPARE TRANSACTION is handled by Database directly");
    }
}
