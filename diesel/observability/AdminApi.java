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

    default JsonObject users() {
        JsonObject body = new JsonObject();
        body.add("users", new JsonArray());
        body.add("roles", new JsonArray());
        return body;
    }

    default JsonObject createUser(String token, String userName, String password, String roles) {
        return unavailable("User management API not available");
    }

    default JsonObject deleteUser(String token, String userName) {
        return unavailable("User management API not available");
    }

    default JsonObject createRole(String token, String roleName) {
        return unavailable("User management API not available");
    }

    default JsonObject deleteRole(String token, String roleName) {
        return unavailable("User management API not available");
    }

    default JsonObject backupStart(String token, String backupDir) {
        return unavailable("Backup API not available");
    }

    default JsonObject backupStatus(String token) {
        JsonObject body = new JsonObject();
        body.addProperty("status", "IDLE");
        body.add("steps", new JsonArray());
        return body;
    }

    default JsonObject bulkStatus(String token) {
        JsonObject body = new JsonObject();
        body.addProperty("state", "IDLE");
        body.addProperty("progressPercent", -1);
        return body;
    }

    default JsonObject replication(String token) {
        JsonObject body = new JsonObject();
        body.addProperty("role", "off");
        return body;
    }

    default JsonObject traces(String token) {
        JsonObject body = new JsonObject();
        body.add("traces", new JsonArray());
        body.addProperty("count", 0);
        return body;
    }

    private static JsonObject unavailable(String message) {
        JsonObject body = new JsonObject();
        body.addProperty("error", message);
        return body;
    }
}
