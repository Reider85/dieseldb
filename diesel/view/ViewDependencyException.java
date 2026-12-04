package diesel.view;

import diesel.DieselException;

public final class ViewDependencyException extends DieselException {

    public ViewDependencyException(String message) {
        super(message);
    }
}
