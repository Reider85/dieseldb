package diesel;

/**
 * Executes a {@code FLUSH CACHE} statement (prompt4 #154): drops cached
 * SELECT results, either the whole result cache or only the entries that
 * depend on one table. Execution is handled by {@code Database}; the DTO
 * carries the optional table name.
 *
 * <p>Supported forms:
 * <ul>
 *   <li>{@code FLUSH CACHE} - drop every cached result</li>
 *   <li>{@code FLUSH CACHE <table>} / {@code FLUSH CACHE TABLE <table>} - drop
 *       only entries depending on that table</li>
 * </ul>
 */
class FlushCacheQuery implements Query<String> {
    private final String tableName;

    /**
     * Creates a FLUSH CACHE query.
     *
     * @param tableName the table whose cached results to drop, or {@code null}
     *                  to flush the whole result cache
     */
    public FlushCacheQuery(String tableName) {
        this.tableName = tableName;
    }

    /**
     * Returns the table whose cached results should be dropped, or
     * {@code null} when the whole cache is flushed.
     *
     * @return the table name, or null
     */
    public String getTableName() {
        return tableName;
    }

    @Override
    public String execute(Table table) {
        throw new UnsupportedOperationException("FLUSH CACHE requires a database");
    }
}
