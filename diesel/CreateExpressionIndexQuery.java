package diesel;

import diesel.function.SqlFunction;

public final class CreateExpressionIndexQuery implements Query<Void> {
    private final String tableName;
    private final SqlFunction function;
    private final String sourceColumn;

    public CreateExpressionIndexQuery(String tableName, SqlFunction function, String sourceColumn) {
        this.tableName = tableName;
        this.function = function;
        this.sourceColumn = sourceColumn;
    }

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
