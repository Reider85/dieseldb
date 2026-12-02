package diesel.constraint;

import diesel.DieselException;

/**
 * Raised when an INSERT or UPDATE would store NULL in a NOT NULL column.
 */
public final class NotNullViolationException extends DieselException {
    public NotNullViolationException(String message) {
        super(message);
    }
}
