package diesel.constraint;

import diesel.Query;
import diesel.Table;

public final class AlterTableAddForeignKeyQuery implements Query<Void> {
    private final ForeignKeyConstraint constraint;

    public AlterTableAddForeignKeyQuery(ForeignKeyConstraint constraint) {
        this.constraint = constraint;
    }

    public ForeignKeyConstraint getConstraint() {
        return constraint;
    }

    @Override
    public Void execute(Table table) {
        table.getDatabase().addForeignKey(table, constraint, constraint.isValidated());
        return null;
    }
}
