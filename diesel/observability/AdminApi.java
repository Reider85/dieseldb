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

    default void logout(String token) {
    }
}
