package diesel;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * Parsed {@code TRUNCATE TABLE t1, t2, ...} statement (prompt4 #151).
 */
public final class TruncateTableQuery implements Query<Void> {

    private final List<String> tableNames;

    public TruncateTableQuery(String tableName) {
        this(Collections.singletonList(tableName));
    }

    public TruncateTableQuery(List<String> tableNames) {
        if (tableNames == null || tableNames.isEmpty()) {
            throw new IllegalArgumentException("TRUNCATE TABLE requires at least one table name");
        }
        this.tableNames = Collections.unmodifiableList(new ArrayList<>(tableNames));
    }

    public List<String> getTableNames() {
        return tableNames;
    }

    @Override
    public Void execute(Table table) {
        throw new UnsupportedOperationException("TRUNCATE TABLE requires a Database context");
    }

    @Override
    public Void execute(Database database, long txid) {
        database.truncateTables(this, null);
        return null;
    }
}
