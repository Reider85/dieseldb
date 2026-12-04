package diesel.view;

import diesel.DieselException;

public final class ViewNotFoundException extends DieselException {

    public ViewNotFoundException(String message) {
        super(message);
    }
}
