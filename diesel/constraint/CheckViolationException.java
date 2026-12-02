package diesel.constraint;

import diesel.DieselException;

public class CheckViolationException extends DieselException {
    private static final long serialVersionUID = 1L;

    public CheckViolationException(String message) {
        super(message);
    }
}
