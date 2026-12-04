package diesel.view;

import diesel.DieselException;

public final class CheckOptionViolationException extends DieselException {

    public CheckOptionViolationException(String message) {
        super(message);
    }
}
