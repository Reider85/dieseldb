package diesel.view;

import diesel.DieselException;

public final class NonUpdatableViewException extends DieselException {

    public NonUpdatableViewException(String message) {
        super(message);
    }
}
