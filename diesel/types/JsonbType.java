package diesel.types;

import java.util.List;

public final class JsonbType {
    public static final String TYPE_NAME = "JSONB";

    private JsonbType() {
        throw new AssertionError("No instances");
    }

    public static JsonbValue parse(String text) {
        return JsonbValue.parse(text);
    }

    public static JsonbValue ofLiteral(String literal) {
        return JsonbValue.ofLiteral(literal);
    }

    public static String canonical(String text) {
        return text == null ? null : JsonbValue.parse(text).text();
    }

    public static String set(String text, List<String> path, String valueLiteral) {
        if (text == null) {
            return null;
        }
        return JsonbValue.parse(text).set(path, JsonbValue.ofLiteral(valueLiteral)).text();
    }
}
