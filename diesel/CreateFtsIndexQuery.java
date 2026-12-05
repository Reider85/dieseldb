package diesel;

import diesel.fts.Language;

class CreateFtsIndexQuery extends CreateIndexQueryBase {

    private final Language language;

    CreateFtsIndexQuery(String tableName, String columnName, Language language) {
        super(tableName, columnName);
        this.language = language;
    }

    Language language() {
        return language;
    }

    @Override
    public Void execute(Table table) {
        table.createFullTextIndex(getColumnName(), language);
        return null;
    }
}
