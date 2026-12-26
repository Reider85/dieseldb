package diesel;

/**
 * Parsed COMMIT PREPARED 'gid' statement (prompt4 #116).
 */
 record CommitPreparedTransactionQuery(String gid) implements TransactionQuery {
    

    @Override
    public String execute(Table table) {
        throw new UnsupportedOperationException("COMMIT PREPARED is handled by Database directly");
    }
}
