package diesel.constraint;

import diesel.Query;
import diesel.Table;

public final class AlterTableAddCheckConstraintQuery implements Query<Void> {
    private final CheckConstraint constraint;

    public AlterTableAddCheckConstraintQuery(CheckConstraint constraint) {
        this.constraint = constraint;
    }

    public CheckConstraint getConstraint() {
        return constraint;
    }

    @Override
    public Void execute(Table table) {
        return null;
    }
}
