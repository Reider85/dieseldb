package diesel.security.rls;

import diesel.Database;
import diesel.Query;
import diesel.Table;

/** Parsed CREATE POLICY statement (prompt4 #119). */
public final class CreatePolicyQuery implements Query<Void> {

    private final RowLevelSecurityPolicy policy;

    public CreatePolicyQuery(String name, String table, RowLevelSecurityPolicy.Command command,
                             String expression) {
        this(name, table, command, expression, RowLevelSecurityPolicy.Kind.PERMISSIVE);
    }

    public CreatePolicyQuery(String name, String table, RowLevelSecurityPolicy.Command command,
                             String expression, RowLevelSecurityPolicy.Kind kind) {
        this.policy = new RowLevelSecurityPolicy(name, table, command, expression, kind);
    }

    public RowLevelSecurityPolicy getPolicy() {
        return policy;
    }

    @Override
    public Void execute(Table table) {
        throw new UnsupportedOperationException("CREATE POLICY requires a Database context");
    }

    @Override
    public Void execute(Database database, long txid) {
        database.createPolicy(this);
        return null;
    }
}
