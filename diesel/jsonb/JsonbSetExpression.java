package diesel.jsonb;

import diesel.types.JsonbType;

import java.io.Serializable;
import java.util.List;

public final class JsonbSetExpression implements Serializable {
    private static final long serialVersionUID = 1L;

    private final List<String> path;
    private final String valueLiteral;

    public JsonbSetExpression(List<String> path, String valueLiteral) {
        this.path = List.copyOf(path);
        this.valueLiteral = valueLiteral;
    }

    public String apply(String jsonText) {
        return JsonbType.set(jsonText, path, valueLiteral);
    }

    @Override
    public String toString() {
        return "jsonb_set('" + String.join(",", path) + "', " + valueLiteral + ")";
    }
}
