package diesel.constraint;

import diesel.DieselException;

/** Raised when DROP CONSTRAINT would leave dependent objects behind (prompt4 #93). */
public final class ConstraintDependencyException extends DieselException {
    public ConstraintDependencyException(String message) {
        super(message);
    }
}
