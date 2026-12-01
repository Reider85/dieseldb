package diesel.constraint;

import diesel.DieselException;

public class ForeignKeyViolationException extends DieselException {
    private static final long serialVersionUID = 1L;

    public ForeignKeyViolationException(String message) {
        super(message);
    }
}
