package diesel.observability;

import com.google.gson.JsonArray;
import com.google.gson.JsonObject;

public interface AdminApi {

    enum Access {
        OK,
        UNAUTHENTICATED,
        FORBIDDEN
    }

    JsonObject login(String userName, String password);

    Access check(String token, String tableName);

    JsonArray tables();

    JsonObject schema(String tableName);

    default JsonObject query(String token, String sql) {
        JsonObject body = new JsonObject();
        body.addProperty("error", "Query API not available");
        return body;
    }

    default JsonObject explain(String token, String sql) {
        JsonObject body = new JsonObject();
        body.addProperty("error", "Explain API not available");
        return body;
    }

    default JsonObject history(String token) {
        JsonObject body = new JsonObject();
        body.add("entries", new JsonArray());
        body.addProperty("count", 0);
        return body;
    }

    default void logout(String token) {
    }
}
