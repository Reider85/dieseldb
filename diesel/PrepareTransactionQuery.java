package diesel;

/**
 * Parsed PREPARE TRANSACTION 'gid' statement (prompt4 #116).
 */
 record PrepareTransactionQuery(String gid) implements TransactionQuery {
    

    @Override
    public String execute(Table table) {
        throw new UnsupportedOperationException("PREPARE TRANSACTION is handled by Database directly");
    }
}
