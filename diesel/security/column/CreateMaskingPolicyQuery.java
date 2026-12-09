package diesel.security.column;

import diesel.Database;
import diesel.Query;
import diesel.Table;

/** Parsed CREATE MASKING POLICY statement (prompt4 #122). */
public final class CreateMaskingPolicyQuery implements Query<Void> {

    private final MaskingPolicy policy;

    public CreateMaskingPolicyQuery(String name, String table, String column, String expression) {
        this.policy = new MaskingPolicy(name, table, column, expression);
    }

    public MaskingPolicy getPolicy() {
        return policy;
    }

    @Override
    public Void execute(Table table) {
        throw new UnsupportedOperationException("CREATE MASKING POLICY requires a Database context");
    }

    @Override
    public Void execute(Database database, long txid) {
        database.createMaskingPolicy(this);
        return null;
    }
}
