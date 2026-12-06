package diesel.function;

import diesel.DieselException;

public class FunctionNotFoundException extends DieselException {
    public FunctionNotFoundException(String message) {
        super(message);
    }
}
