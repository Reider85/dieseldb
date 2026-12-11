package diesel;

/**
 * Executes a CREATE BITMAP INDEX statement (Prompt4 #135). The optional index
 * name is retained for DDL round-tripping; like the other secondary indexes,
 * the table registers the index under its column name.
 *
 * @see CreateIndexQueryBase
 */
class CreateBitmapIndexQuery extends CreateIndexQueryBase {
    /**
     * Creates a bitmap index query.
     *
     * @param tableName  the table to index
     * @param columnName the low-cardinality column to index
     */
    CreateBitmapIndexQuery(String tableName, String columnName) {
        super(tableName, columnName);
    }

    /**
     * Creates a named bitmap index query.
     *
     * @param tableName  the table to index
     * @param columnName the low-cardinality column to index
     * @param indexName  the index name from the DDL
     */
    CreateBitmapIndexQuery(String tableName, String columnName, String indexName) {
        super(tableName, columnName, indexName);
    }

    /**
     * Builds the bitmap index on the table.
     *
     * @param table the table to index
     * @return null on success
     */
    @Override
    public Void execute(Table table) {
        table.createBitmapIndex(getColumnName(), getIndexName());
        return null;
    }
}
