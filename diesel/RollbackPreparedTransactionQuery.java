package diesel;

/**
 * Parsed ROLLBACK PREPARED 'gid' statement (prompt4 #116).
 */
 record RollbackPreparedTransactionQuery(String gid) implements TransactionQuery {
    

    @Override
    public String execute(Table table) {
        throw new UnsupportedOperationException("ROLLBACK PREPARED is handled by Database directly");
    }
}
