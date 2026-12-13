package diesel;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import diesel.observability.AdminApiHandler;
import diesel.observability.MetricsHttpServer;
import diesel.security.Authenticator;
import diesel.security.Session;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("network")
class SchemaViewerTest {

    @TempDir
    Path tempDir;

    private Database database;
    private Authenticator authenticator;
    private MetricsHttpServer server;
    private String token;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE SV_USERS (ID LONG PRIMARY KEY, NAME STRING, AGE INTEGER)", null);
        database.executeQuery("CREATE INDEX SV_IDX_AGE ON SV_USERS(AGE)", null);
        database.executeQuery("CREATE TABLE SV_ORDERS (ID LONG PRIMARY KEY, USER_ID LONG, "
                + "FOREIGN KEY (USER_ID) REFERENCES SV_USERS(ID))", null);
        database.getUserStore().ensureDefaultAdmin();
        database.getUserStore().updatePassword("admin", "sv-secret");
        authenticator = new Authenticator(database.getUserStore());
        Session session = authenticator.authenticate("admin", "sv-secret");
        token = session.getToken().getId().toString();
        server = new MetricsHttpServer("127.0.0.1", 0, null,
                AdminUiSupport.forDatabase(database, authenticator));
        assertTrue(server.start());
    }

    @AfterEach
    void tearDown() {
        server.stop();
        database.close();
    }

    @Test
    void listsUserTablesWithoutSystemTables() throws IOException {
        AdminHttp.Response response = request("GET", AdminApiHandler.TABLES_PATH, token, null);
        assertEquals(200, response.status());
        JsonArray tables = response.body().getAsJsonArray("tables");
        assertTrue(contains(tables, "SV_USERS"));
        assertTrue(contains(tables, "SV_ORDERS"));
        assertFalse(contains(tables, "DIESEL_USERS"));
    }

    @Test
    void showsColumnsIndexesAndForeignKeys() throws IOException {
        JsonObject users = request("GET", AdminApiHandler.SCHEMA_PATH + "?table=SV_USERS",
                token, null).body();
        assertEquals("SV_USERS", users.get("table").getAsString());
        JsonArray columns = users.getAsJsonArray("columns");
        assertTrue(hasField(columns, "name", "ID"));
        assertTrue(hasField(columns, "name", "AGE"));
        assertTrue(hasPrimaryKey(columns, "ID"));
        assertTrue(hasField(users.getAsJsonArray("indexes"), "name", "AGE"));

        JsonObject orders = request("GET", AdminApiHandler.SCHEMA_PATH + "?table=SV_ORDERS",
                token, null).body();
        assertTrue(hasField(orders.getAsJsonArray("columns"), "name", "USER_ID"));
        JsonArray foreignKeys = orders.getAsJsonArray("foreignKeys");
        assertEquals(1, foreignKeys.size());
        JsonObject foreignKey = foreignKeys.get(0).getAsJsonObject();
        assertEquals("USER_ID", foreignKey.get("column").getAsString());
        assertEquals("SV_USERS", foreignKey.get("parentTable").getAsString());
        assertEquals("ID", foreignKey.get("parentColumn").getAsString());
    }

    @Test
    void unknownTableReturnsNotFound() throws IOException {
        AdminHttp.Response response = request("GET", AdminApiHandler.SCHEMA_PATH + "?table=NO_SUCH_TABLE",
                token, null);
        assertEquals(404, response.status());
    }

    @Test
    void missingTokenRedirectsToLogin() throws IOException {
        AdminHttp.Response response = request("GET", AdminApiHandler.TABLES_PATH, null, null);
        assertEquals(401, response.status());
        assertEquals("/login", response.body().get("redirectTo").getAsString());
    }

    private AdminHttp.Response request(String method, String path, String authToken, String payload)
            throws IOException {
        return AdminHttp.request(server.getPort(), method, path, authToken, payload);
    }

    private static boolean contains(JsonArray array, String value) {
        for (JsonElement element : array) {
            if (value.equals(element.getAsString())) {
                return true;
            }
        }
        return false;
    }

    private static boolean hasPrimaryKey(JsonArray columns, String name) {
        for (JsonElement element : columns) {
            JsonObject column = element.getAsJsonObject();
            JsonElement columnName = column.get("name");
            JsonElement primaryKey = column.get("primaryKey");
            if (columnName != null && name.equals(columnName.getAsString())
                    && primaryKey != null && primaryKey.getAsBoolean()) {
                return true;
            }
        }
        return false;
    }

    private static boolean hasField(JsonArray array, String field, String value) {
        for (JsonElement element : array) {
            JsonObject object = element.getAsJsonObject();
            JsonElement actual = object.get(field);
            if (actual != null && value.equals(actual.getAsString())) {
                return true;
            }
        }
        return false;
    }
}
