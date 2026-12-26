package diesel;

import diesel.function.SqlFunction;

public record CreateExpressionIndexQuery(String tableName, SqlFunction function, String sourceColumn) implements Query<Void> {
    public String getTableName() {
        return tableName;
    }

    public SqlFunction getFunction() {
        return function;
    }

    public String getSourceColumn() {
        return sourceColumn;
    }

    @Override
    public Void execute(Table table) {
        throw new UnsupportedOperationException("CREATE INDEX on expression requires database context");
    }

    @Override
    public Void execute(Database database, long txid) {
        database.executeCreateExpressionIndex(this, null);
        return null;
    }

    @Override
    public Table extractTableForQuery(Database database, long txid) {
        return null;
    }
}
