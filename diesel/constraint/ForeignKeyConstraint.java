package diesel.constraint;

import java.io.Serializable;
import java.util.Locale;

public final class ForeignKeyConstraint implements Serializable, NamedConstraint {
    private static final long serialVersionUID = 1L;

    public enum ReferentialAction {
        NO_ACTION,
        RESTRICT,
        CASCADE,
        SET_NULL
    }

    private final String name;
    private final String childTable;
    private final String childColumn;
    private final String parentTable;
    private final String parentColumn;
    private final ReferentialAction onDelete;
    private final ReferentialAction onUpdate;
    private final Boolean validated;

    /** Parameter object grouping all foreign key definition fields. */
    public record Spec(String name, String childTable, String childColumn,
                       String parentTable, String parentColumn,
                       ReferentialAction onDelete, ReferentialAction onUpdate,
                       boolean validated) {
    }

    public ForeignKeyConstraint(String name, String childTable, String childColumn,
                                String parentTable, String parentColumn,
                                ReferentialAction onDelete, ReferentialAction onUpdate) {
        this(new Spec(name, childTable, childColumn, parentTable, parentColumn,
                onDelete, onUpdate, true));
    }

    public ForeignKeyConstraint(Spec spec) {
        this.name = normalizeName(spec.name());
        this.childTable = normalizeIdentifier(spec.childTable(), "child table");
        this.childColumn = normalizeIdentifier(spec.childColumn(), "child column");
        this.parentTable = normalizeIdentifier(spec.parentTable(), "parent table");
        this.parentColumn = normalizeIdentifier(spec.parentColumn(), "parent column");
        this.onDelete = spec.onDelete() == null ? ReferentialAction.RESTRICT : spec.onDelete();
        this.onUpdate = spec.onUpdate() == null ? ReferentialAction.NO_ACTION : spec.onUpdate();
        this.validated = spec.validated();
    }

    private static String normalizeName(String name) {
        if (name == null || name.isBlank()) {
            return null;
        }
        String unquoted = name.trim();
        if (unquoted.length() >= 2 && unquoted.charAt(0) == '"'
                && unquoted.charAt(unquoted.length() - 1) == '"') {
            unquoted = unquoted.substring(1, unquoted.length() - 1);
        }
        return unquoted.toUpperCase(Locale.ROOT);
    }

    private static String normalizeIdentifier(String value, String label) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("Foreign key " + label + " must not be blank");
        }
        String unquoted = value.trim();
        if (unquoted.length() >= 2 && unquoted.charAt(0) == '"'
                && unquoted.charAt(unquoted.length() - 1) == '"') {
            return unquoted.substring(1, unquoted.length() - 1);
        }
        return unquoted.toUpperCase(Locale.ROOT);
    }

    public String getName() {
        return name;
    }

    public String getChildTable() {
        return childTable;
    }

    public String getChildColumn() {
        return childColumn;
    }

    public String getParentTable() {
        return parentTable;
    }

    public String getParentColumn() {
        return parentColumn;
    }

    public ReferentialAction getOnDelete() {
        return onDelete;
    }

    public ReferentialAction getOnUpdate() {
        return onUpdate;
    }

    public boolean isValidated() {
        return validated == null || validated;
    }

    public ForeignKeyConstraint withValidated(boolean newValidated) {
        if (isValidated() == newValidated && validated != null) {
            return this;
        }
        return new ForeignKeyConstraint(new Spec(name, childTable, childColumn, parentTable,
                parentColumn, onDelete, onUpdate, newValidated));
    }

    public String describe() {
        StringBuilder text = new StringBuilder("FOREIGN KEY (").append(childColumn)
                .append(") REFERENCES ").append(parentTable).append('(').append(parentColumn).append(')');
        if (onDelete != ReferentialAction.RESTRICT) {
            text.append(" ON DELETE ").append(onDelete.name().replace('_', ' '));
        }
        if (onUpdate != ReferentialAction.NO_ACTION) {
            text.append(" ON UPDATE ").append(onUpdate.name().replace('_', ' '));
        }
        return text.toString();
    }
}
