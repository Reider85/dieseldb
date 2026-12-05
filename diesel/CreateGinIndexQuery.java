package diesel;

class CreateGinIndexQuery extends CreateIndexQueryBase {

    CreateGinIndexQuery(String tableName, String columnName) {
        super(tableName, columnName);
    }

    @Override
    public Void execute(Table table) {
        table.createGinIndex(getColumnName());
        return null;
    }
}
