package diesel.constraint;

import diesel.Query;
import diesel.Table;

public record AlterTableAddForeignKeyQuery(ForeignKeyConstraint constraint) implements Query<Void> {
    public ForeignKeyConstraint getConstraint() {
        return constraint;
    }

    @Override
    public Void execute(Table table) {
        table.getDatabase().addForeignKey(table, constraint, constraint.isValidated());
        return null;
    }
}
