package diesel.constraint;

import diesel.Query;
import diesel.Table;

public record AlterTableAddCheckConstraintQuery(CheckConstraint constraint) implements Query<Void> {
    public CheckConstraint getConstraint() {
        return constraint;
    }

    @Override
    public Void execute(Table table) {
        return null;
    }
}
