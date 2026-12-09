package diesel.security.column;

import diesel.Query;
import diesel.Table;
import diesel.security.Privilege;
import java.util.List;

/** Parsed {@code REVOKE SELECT|UPDATE (cols) ON table FROM role} (prompt4 #122). */
public final class ColumnRevokeQuery implements Query<String> {

    private final String roleName;
    private final Privilege.Action action;
    private final String tableName;
    private final List<String> columns;

    public ColumnRevokeQuery(String roleName, Privilege.Action action, String tableName, List<String> columns) {
        this.roleName = roleName;
        this.action = action;
        this.tableName = tableName;
        this.columns = List.copyOf(columns);
    }

    public String getRoleName() {
        return roleName;
    }

    public Privilege.Action getAction() {
        return action;
    }

    public String getTableName() {
        return tableName;
    }

    public List<String> getColumns() {
        return columns;
    }

    @Override
    public String execute(Table table) {
        throw new UnsupportedOperationException("Column REVOKE requires a Database context");
    }
}
