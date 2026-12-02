package diesel.constraint;

import diesel.Table;
import java.util.HashMap;
import java.util.Map;

public final class ConstraintValidationJob implements Runnable {
    private final Table child;
    private final ForeignKeyConstraint constraint;
    private final String tableName;
    private final String constraintName;
    private final long rowsTotal;
    private volatile String state = "RUNNING";
    private volatile long rowsValidated;
    private volatile String message = "";

    public ConstraintValidationJob(Table child, ForeignKeyConstraint constraint) {
        this.child = child;
        this.constraint = constraint;
        this.tableName = child.getName();
        this.constraintName = constraint.getName();
        this.rowsTotal = child.getRowCount();
    }

    public Table getChild() {
        return child;
    }

    public ForeignKeyConstraint getConstraint() {
        return constraint;
    }

    public String getTableName() {
        return tableName;
    }

    public String getConstraintName() {
        return constraintName;
    }

    public boolean succeeded() {
        return "COMPLETED".equals(state);
    }

    public void complete() {
        state = "COMPLETED";
        message = "Validated " + rowsValidated + " row(s)";
    }

    public void fail(String failureMessage) {
        state = "FAILED";
        message = failureMessage;
    }

    @Override
    public void run() {
        try {
            ConstraintValidator.forTable(child).validateExistingRows(child, constraint,
                    count -> rowsValidated = count, () -> Thread.currentThread().isInterrupted());
            complete();
        } catch (RuntimeException e) {
            fail(String.valueOf(e.getMessage()));
        }
    }

    public Map<String, Object> statusRow() {
        int percent;
        if (rowsTotal <= 0) {
            percent = "RUNNING".equals(state) ? 0 : 100;
        } else {
            percent = (int) Math.min(100L, rowsValidated * 100L / rowsTotal);
        }
        Map<String, Object> row = new HashMap<>();
        row.put("OPERATION", "VALIDATE CONSTRAINT");
        row.put("TABLE_NAME", tableName);
        row.put("CONSTRAINT_NAME", constraintName);
        row.put("STATE", state);
        row.put("PROGRESS_PERCENT", percent);
        row.put("ROWS_COPIED", rowsValidated);
        row.put("ROWS_TOTAL", rowsTotal);
        row.put("MESSAGE", message);
        return row;
    }
}
